package uk.gov.nationalarchives.aggregate.processing.modules.orchestration

import cats.effect.IO
import com.typesafe.config.{Config, ConfigFactory}
import com.typesafe.scalalogging.Logger
import graphql.codegen.types.ConsignmentStatusInput
import io.circe.Encoder
import uk.gov.nationalarchives.aggregate.processing.modules.Common.ProcessErrorType.EventError
import uk.gov.nationalarchives.aggregate.processing.modules.Common.ProcessErrorValue.Invalid
import uk.gov.nationalarchives.aggregate.processing.modules.Common.ProcessType.{AggregateProcessing, Orchestration}
import uk.gov.nationalarchives.aggregate.processing.modules.ErrorHandling
import uk.gov.nationalarchives.aggregate.processing.modules.ErrorHandling.BaseError
import uk.gov.nationalarchives.aggregate.processing.modules.orchestration.TransferOrchestration._
import uk.gov.nationalarchives.aggregate.processing.persistence.GraphQlApi
import uk.gov.nationalarchives.aggregate.processing.persistence.GraphQlApi.{backend, keycloakDeployment}
import uk.gov.nationalarchives.aggregate.processing.utilities.NotificationsClient.UploadEvent
import uk.gov.nationalarchives.aggregate.processing.utilities.{KeycloakClient, NotificationsClient}
import uk.gov.nationalarchives.aws.utils.stepfunction.StepFunctionClients.sfnAsyncClient
import uk.gov.nationalarchives.aws.utils.stepfunction.StepFunctionUtils
import uk.gov.nationalarchives.tdr.common.utils.objectkeycontext.AssetSources.AssetSource
import uk.gov.nationalarchives.tdr.common.utils.objectkeycontext.ObjectCategories.Records
import uk.gov.nationalarchives.tdr.common.utils.serviceinputs.Inputs.{BackendChecksInput, MetadataValidationInput}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusTypes.{DraftMetadataType, DraftMetadataUploadType, UploadType}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues._

import java.util.UUID
import scala.concurrent.ExecutionContext.Implicits.global

class TransferOrchestration(
    persistenceApi: GraphQlApi,
    stepFunctionUtils: StepFunctionUtils,
    notificationUtils: NotificationsClient,
    keycloakConfigurations: KeycloakClient,
    config: Config
)(implicit logger: Logger) {
  private lazy val errorHandling = ErrorHandling()

  def orchestrate[T <: Product](orchestrationEvent: T): IO[OrchestrationResult] = {
    orchestrationEvent match {
      case aggregateProcessingEvent: AggregateProcessingEvent => orchestrateProcessingEvent(aggregateProcessingEvent)
      case _                                                  =>
        val error = TransferError(None, s"$Orchestration.$EventError.$Invalid", s"Unrecognized orchestration event: ${orchestrationEvent.getClass.getName}")
        errorHandling.handleError(error, logger)
        IO(OrchestrationResult(None, success = false, Some(error)))
    }
  }

  private def orchestrateProcessingEvent(event: AggregateProcessingEvent): IO[OrchestrationResult] = {
    val consignmentId = event.consignmentId
    val userId = event.userId
    val errors = event.processingErrors
    val uploadStatus: StatusValue = if (errors) FailedValue else CompletedValue

    for {
      stateUpdated <- IO
        .defer(persistenceApi.updateState(consignmentId, UploadType, uploadStatus, Some(userId)))
        .as(true)
        .handleErrorWith { err =>
          IO(logger.error(s"Failed to update upload state for consignment $consignmentId", err)).as(false)
        }
      notificationStatus <-
        if (errors || !stateUpdated) {
          val message = List(
            Option.when(errors)("One or more assets failed to process."),
            Option.when(!stateUpdated)("Failed to update the upload state.")
          ).flatten.mkString(" ")

          val transferError = TransferError(
            Some(consignmentId),
            s"$AggregateProcessing.${CompletedWithIssuesValue.value}",
            message
          )
          IO(errorHandling.handleError(transferError, logger)).as(FailedValue)
        } else {
          (triggerBackendChecksSfn(event) *> triggerDraftMetadataSfn(event)).as(CompletedValue)
        }

      details <- persistenceApi.getConsignmentDetails(consignmentId)
      user <- IO.fromFuture(IO(keycloakConfigurations.userDetails(userId.toString)))
      _ <- notificationUtils.publishUploadEvent(
        UploadEvent(
          transferringBodyName = details.flatMap(_.transferringBodyName).get,
          consignmentReference = details.map(_.consignmentReference).get,
          consignmentId = consignmentId.toString,
          status = notificationStatus.value,
          userId = userId.toString,
          userEmail = user.email,
          assetSource = event.assetSource.id,
          environment = config.getString("environment")
        )
      )
    } yield OrchestrationResult(Some(consignmentId), success = stateUpdated)
  }

  private def triggerStepFunction[T <: Product: Encoder](arnKey: String, input: T, consignmentId: UUID): IO[Unit] = {
    val stepName = s"transfer_service_$consignmentId"
    val arn = config.getString(arnKey)
    stepFunctionUtils
      .startExecution(arn, input, Some(stepName))
      .handleErrorWith { ex =>
        IO(logger.error(ex.getMessage)) *> IO(
          errorHandling.handleError(
            TransferError(Some(consignmentId), s"$AggregateProcessing.${CompletedWithIssuesValue.value}", s"Step function error: ${ex.getMessage}"),
            logger
          )
        )
      }
      .void
  }

  private def triggerBackendChecksSfn(event: AggregateProcessingEvent): IO[Unit] = {
    val consignmentId = event.consignmentId
    val assetSource = event.assetSource.id
    logger.info(s"Triggering file checks for consignment: $consignmentId")
    triggerStepFunction(
      arnKey = "sfn.backendChecksArn",
      input = BackendChecksInput(consignmentId.toString, Some(s"${event.userId}/$assetSource/$consignmentId/${Records.id}")),
      consignmentId = consignmentId
    )
  }

  private def triggerDraftMetadataSfn(event: AggregateProcessingEvent): IO[Unit] = {
    val consignmentId = event.consignmentId
    if (event.suppliedMetadata) {
      logger.info(s"Triggering draft metadata validation for consignment: $consignmentId")
      val draftMetadataStatusInput = ConsignmentStatusInput(consignmentId, DraftMetadataType.id, Some(InProgressValue.value), Some(event.userId), None)
      val draftUploadStatusInput = ConsignmentStatusInput(consignmentId, DraftMetadataUploadType.id, Some(CompletedValue.value), Some(event.userId), None)
      for {
        _ <- persistenceApi.addConsignmentStatus(draftUploadStatusInput)
        _ <- persistenceApi.addConsignmentStatus(draftMetadataStatusInput)
        _ <- triggerStepFunction(
          arnKey = "sfn.metadataChecksArn",
          input = MetadataValidationInput(consignmentId.toString, "draft-metadata.csv"),
          consignmentId = consignmentId
        )
      } yield ()
    } else IO.unit
  }
}

object TransferOrchestration {
  val config: Config = ConfigFactory.load()
  val logger = Logger[TransferOrchestration]

  case class AggregateProcessingEvent(assetSource: AssetSource, userId: UUID, consignmentId: UUID, processingErrors: Boolean, suppliedMetadata: Boolean)

  case class TransferError(consignmentId: Option[UUID], errorCode: String, errorMessage: String) extends BaseError {
    override def toString: String = {
      s"${this.simpleName}: consignmentId: $consignmentId, errorCode: $errorCode, errorMessage: $errorMessage"
    }
  }

  case class OrchestrationResult(consignmentId: Option[UUID], success: Boolean, error: Option[TransferError] = None)

  val stepFunctionUtils = StepFunctionUtils(sfnAsyncClient(config.getString("sfn.endpoint")))
  private val notificationsClient = NotificationsClient(config)
  val keycloakClient = KeycloakClient(config)

  def apply() = new TransferOrchestration(GraphQlApi(), stepFunctionUtils, notificationsClient, keycloakClient, config)(logger)
}
