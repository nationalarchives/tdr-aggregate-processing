package uk.gov.nationalarchives.aggregate.processing.modules.orchestration

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.typesafe.config.ConfigFactory
import com.typesafe.scalalogging.Logger
import graphql.codegen.AddConsignmentStatus.addConsignmentStatus.AddConsignmentStatus
import graphql.codegen.GetConsignment.getConsignment
import graphql.codegen.types.ConsignmentStatusInput
import io.circe.Encoder
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.times
import org.mockito.MockitoSugar.{mock, never, verify, when}
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper
import org.slf4j.{Logger => UnderlyingLogger}
import software.amazon.awssdk.services.sfn.model.StartExecutionResponse
import software.amazon.awssdk.services.sns.model.PublishResponse
import uk.gov.nationalarchives.aggregate.processing.ExternalServiceSpec
import uk.gov.nationalarchives.aggregate.processing.modules.orchestration.TransferOrchestration.AggregateProcessingEvent
import uk.gov.nationalarchives.aggregate.processing.persistence.GraphQlApi
import uk.gov.nationalarchives.aggregate.processing.utilities.NotificationsClient.UploadEvent
import uk.gov.nationalarchives.aggregate.processing.utilities.{KeycloakClient, NotificationsClient}
import uk.gov.nationalarchives.aws.utils.stepfunction.StepFunctionUtils
import uk.gov.nationalarchives.tdr.common.utils.objectkeycontext.AssetSources.{AssetSource, SharePoint}
import uk.gov.nationalarchives.tdr.common.utils.serviceinputs.Inputs.{BackendChecksInput, MetadataValidationInput}
import uk.gov.nationalarchives.tdr.common.utils.statecontrol.StateChangeException
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusTypes.{StatusType, UploadType}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues.{CompletedValue, FailedValue, StatusValue}
import uk.gov.nationalarchives.tdr.keycloak.KeycloakUtils.UserDetails

import java.time.ZonedDateTime
import java.util.UUID
import scala.concurrent.Future

class TransferOrchestrationSpec extends ExternalServiceSpec {
  val assetSource: AssetSource = SharePoint
  val consignmentId: UUID = UUID.randomUUID()
  val userId: UUID = UUID.randomUUID()
  val userEmail = "test@test.com"
  val transferringBody = "transferringBody"
  val consignmentRef = "consignmentRef"
  val consignmentDetailsResponseStub = IO(
    Some(
      getConsignment.GetConsignment(
        userId,
        None,
        None,
        consignmentRef,
        None,
        None,
        Some(transferringBody),
        Nil
      )
    )
  )

  "orchestrate" should "trigger backend processing, update the consignment status and send an upload complete sns message when asset processing event does not contain errors" in {
    val mockLogger = mock[UnderlyingLogger]
    val mockGraphQlApi = mock[GraphQlApi]
    val sfnUtils = mock[StepFunctionUtils]
    val notificationUtils = mock[NotificationsClient]
    val keycloakConfigurations = mock[KeycloakClient]
    val config = ConfigFactory.load()

    val sfnArnCaptor: ArgumentCaptor[String] = ArgumentCaptor.forClass(classOf[String])
    val sfnInputCaptor: ArgumentCaptor[BackendChecksInput] = ArgumentCaptor.forClass(classOf[BackendChecksInput])
    val sfnNameCaptor: ArgumentCaptor[Option[String]] = ArgumentCaptor.forClass(classOf[Option[String]])
    val snsArgCaptor: ArgumentCaptor[UploadEvent] = ArgumentCaptor.forClass(classOf[UploadEvent])

    when(mockLogger.isInfoEnabled()).thenReturn(true)
    when(mockLogger.isErrorEnabled()).thenReturn(true)
    when(mockGraphQlApi.updateState(any[UUID], any[StatusType], any[StatusValue], any[Option[UUID]])).thenReturn(IO(Some(1)))
    when(mockGraphQlApi.getConsignmentDetails(consignmentId)).thenReturn(consignmentDetailsResponseStub)
    when(sfnUtils.startExecution(any[String], any[BackendChecksInput], any[Option[String]])(any[Encoder[BackendChecksInput]]))
      .thenReturn(IO.pure(StartExecutionResponse.builder.build))
    when(keycloakConfigurations.userDetails(userId.toString)).thenReturn(Future.successful(UserDetails(userEmail, "test", "test")))
    when(notificationUtils.publishUploadEvent(any[NotificationsClient.UploadEvent])).thenReturn(IO.pure(PublishResponse.builder.build()))

    val event = AggregateProcessingEvent(assetSource, userId, consignmentId, processingErrors = false, suppliedMetadata = false)

    val result = new TransferOrchestration(mockGraphQlApi, sfnUtils, notificationUtils, keycloakConfigurations, config)(Logger(mockLogger)).orchestrate(event).unsafeRunSync()
    result.consignmentId.get shouldBe consignmentId
    result.success shouldBe true
    result.error shouldBe None

    verify(mockLogger).info(s"Triggering file checks for consignment: {}", consignmentId)
    verify(mockLogger, never).isErrorEnabled()

    verify(mockGraphQlApi).updateState(consignmentId, UploadType, CompletedValue, Some(userId))
    verify(mockGraphQlApi).getConsignmentDetails(consignmentId)

    verify(keycloakConfigurations).userDetails(userId.toString)
    verify(sfnUtils, times(1)).startExecution(any[String], any, any[Option[String]])(any())
    verify(sfnUtils).startExecution(sfnArnCaptor.capture(), sfnInputCaptor.capture(), sfnNameCaptor.capture())(any[Encoder[BackendChecksInput]])
    sfnArnCaptor.getValue shouldBe config.getString("sfn.backendChecksArn")
    sfnInputCaptor.getValue shouldBe BackendChecksInput(
      consignmentId.toString,
      Some(s"$userId/sharepoint/$consignmentId/records")
    )
    sfnNameCaptor.getValue shouldBe Some(s"transfer_service_$consignmentId")

    verify(notificationUtils).publishUploadEvent(snsArgCaptor.capture())
    snsArgCaptor.getValue.userEmail shouldBe userEmail
    snsArgCaptor.getValue.userId shouldBe userId.toString
    snsArgCaptor.getValue.consignmentId shouldBe consignmentId.toString
    snsArgCaptor.getValue.status shouldBe "Completed"
    snsArgCaptor.getValue.transferringBodyName shouldBe transferringBody
    snsArgCaptor.getValue.consignmentReference shouldBe consignmentRef
    snsArgCaptor.getValue.assetSource shouldBe assetSource.id
  }

  "orchestrate" should "trigger backend processing, draft metadata sfn, update the consignment status and send an upload complete sns message when asset processing event does not contain errors and supplied metadata is provided" in {
    val mockLogger = mock[UnderlyingLogger]
    val mockGraphQlApi = mock[GraphQlApi]
    val sfnUtils = mock[StepFunctionUtils]
    val notificationUtils = mock[NotificationsClient]
    val keycloakConfigurations = mock[KeycloakClient]
    val config = ConfigFactory.load()

    val consignmentStatusInputCaptor: ArgumentCaptor[ConsignmentStatusInput] = ArgumentCaptor.forClass(classOf[ConsignmentStatusInput])
    val backendSfnArnCaptor: ArgumentCaptor[String] = ArgumentCaptor.forClass(classOf[String])
    val backendSfnInputCaptor: ArgumentCaptor[BackendChecksInput] = ArgumentCaptor.forClass(classOf[BackendChecksInput])
    val backendSfnNameCaptor: ArgumentCaptor[Option[String]] = ArgumentCaptor.forClass(classOf[Option[String]])

    val draftMetadataSfnArnCaptor: ArgumentCaptor[String] = ArgumentCaptor.forClass(classOf[String])
    val draftMetadataSfnInputCaptor: ArgumentCaptor[MetadataValidationInput] = ArgumentCaptor.forClass(classOf[MetadataValidationInput])
    val draftMetadataSfnNameCaptor: ArgumentCaptor[Option[String]] = ArgumentCaptor.forClass(classOf[Option[String]])

    val snsArgCaptor: ArgumentCaptor[UploadEvent] = ArgumentCaptor.forClass(classOf[UploadEvent])

    when(mockLogger.isInfoEnabled()).thenReturn(true)
    when(mockLogger.isErrorEnabled()).thenReturn(true)
    when(mockGraphQlApi.updateState(any[UUID], any[StatusType], any[StatusValue], any[Option[UUID]])).thenReturn(IO(Some(1)))
    when(mockGraphQlApi.addConsignmentStatus(any[ConsignmentStatusInput]))
      .thenReturn(
        IO(
          AddConsignmentStatus(
            consignmentStatusId = UUID.randomUUID(),
            consignmentId,
            statusType = "DraftMetadata",
            value = "InProgress",
            createdDatetime = ZonedDateTime.now(),
            modifiedDatetime = Some(ZonedDateTime.now())
          )
        )
      )
    when(mockGraphQlApi.getConsignmentDetails(consignmentId)).thenReturn(consignmentDetailsResponseStub)
    when(sfnUtils.startExecution(any[String], any[BackendChecksInput], any[Option[String]])(any[Encoder[BackendChecksInput]]))
      .thenReturn(IO.pure(StartExecutionResponse.builder.build))
    when(sfnUtils.startExecution(any[String], any[MetadataValidationInput], any[Option[String]])(any[Encoder[MetadataValidationInput]]))
      .thenReturn(IO.pure(StartExecutionResponse.builder.build))
    when(keycloakConfigurations.userDetails(userId.toString)).thenReturn(Future.successful(UserDetails(userEmail, "test", "test")))
    when(notificationUtils.publishUploadEvent(any[NotificationsClient.UploadEvent])).thenReturn(IO.pure(PublishResponse.builder.build()))

    val event = AggregateProcessingEvent(assetSource, userId, consignmentId, processingErrors = false, suppliedMetadata = true)

    val result = new TransferOrchestration(mockGraphQlApi, sfnUtils, notificationUtils, keycloakConfigurations, config)(Logger(mockLogger)).orchestrate(event).unsafeRunSync()
    result.consignmentId.get shouldBe consignmentId
    result.success shouldBe true
    result.error shouldBe None

    verify(mockLogger).info(s"Triggering file checks for consignment: {}", consignmentId)
    verify(mockLogger).info(s"Triggering draft metadata validation for consignment: {}", consignmentId)
    verify(mockLogger, never).isErrorEnabled()
    verify(mockGraphQlApi, times(1)).updateState(consignmentId, UploadType, CompletedValue, Some(userId))
    verify(mockGraphQlApi, times(2)).addConsignmentStatus(consignmentStatusInputCaptor.capture())
    val capturedStatuses = consignmentStatusInputCaptor.getAllValues
    capturedStatuses.size() shouldBe 2

    val draftMetadataUploadStatus = capturedStatuses.get(0)
    draftMetadataUploadStatus.consignmentId shouldBe consignmentId
    draftMetadataUploadStatus.statusType shouldBe "DraftMetadataUpload"
    draftMetadataUploadStatus.statusValue.get shouldBe "Completed"
    draftMetadataUploadStatus.userIdOverride.get shouldBe userId

    val draftMetadataStatus = capturedStatuses.get(1)
    draftMetadataStatus.consignmentId shouldBe consignmentId
    draftMetadataStatus.statusType shouldBe "DraftMetadata"
    draftMetadataStatus.statusValue.get shouldBe "InProgress"
    draftMetadataStatus.userIdOverride.get shouldBe userId

    verify(mockGraphQlApi).getConsignmentDetails(consignmentId)
    verify(keycloakConfigurations).userDetails(userId.toString)

    verify(sfnUtils, times(2)).startExecution(any[String], any, any[Option[String]])(any())
    verify(sfnUtils).startExecution(backendSfnArnCaptor.capture(), backendSfnInputCaptor.capture(), backendSfnNameCaptor.capture())(any[Encoder[BackendChecksInput]])
    verify(sfnUtils).startExecution(draftMetadataSfnArnCaptor.capture(), draftMetadataSfnInputCaptor.capture(), draftMetadataSfnNameCaptor.capture())(
      any[Encoder[MetadataValidationInput]]
    )
    backendSfnArnCaptor.getValue shouldBe config.getString("sfn.backendChecksArn")
    draftMetadataSfnArnCaptor.getValue shouldBe config.getString("sfn.metadataChecksArn")
    backendSfnInputCaptor.getValue shouldBe BackendChecksInput(
      consignmentId.toString,
      Some(s"$userId/sharepoint/$consignmentId/records")
    )
    draftMetadataSfnInputCaptor.getValue shouldBe MetadataValidationInput(consignmentId.toString, "draft-metadata.csv")
    backendSfnNameCaptor.getValue shouldBe Some(s"transfer_service_$consignmentId")
    draftMetadataSfnNameCaptor.getValue shouldBe Some(s"transfer_service_$consignmentId")

    verify(notificationUtils).publishUploadEvent(snsArgCaptor.capture())
    snsArgCaptor.getValue.userEmail shouldBe userEmail
    snsArgCaptor.getValue.userId shouldBe userId.toString
    snsArgCaptor.getValue.consignmentId shouldBe consignmentId.toString
    snsArgCaptor.getValue.status shouldBe "Completed"
    snsArgCaptor.getValue.transferringBodyName shouldBe transferringBody
    snsArgCaptor.getValue.consignmentReference shouldBe consignmentRef
    snsArgCaptor.getValue.assetSource shouldBe assetSource.id
  }

  "orchestrate" should "log an error for asset processing event, update the consignment status correctly and send a upload failed sns message when asset processing contains errors" in {
    val mockLogger = mock[UnderlyingLogger]
    val mockGraphQlApi = mock[GraphQlApi]
    val sfnUtils = mock[StepFunctionUtils]
    val notificationUtils = mock[NotificationsClient]
    val keycloakConfigurations = mock[KeycloakClient]
    val config = ConfigFactory.load()
    val snsArgCaptor: ArgumentCaptor[UploadEvent] = ArgumentCaptor.forClass(classOf[UploadEvent])

    when(mockLogger.isErrorEnabled()).thenReturn(true)
    when(mockGraphQlApi.updateState(any[UUID], any[StatusType], any[StatusValue], any[Option[UUID]])).thenReturn(IO(Some(1)))
    when(mockGraphQlApi.getConsignmentDetails(consignmentId)).thenReturn(consignmentDetailsResponseStub)
    when(keycloakConfigurations.userDetails(userId.toString)).thenReturn(Future.successful(UserDetails(userEmail, "test", "test")))
    when(notificationUtils.publishUploadEvent(any[NotificationsClient.UploadEvent])).thenReturn(IO.pure(PublishResponse.builder.build()))

    val event = AggregateProcessingEvent(assetSource, userId, consignmentId, processingErrors = true, suppliedMetadata = false)

    val result = new TransferOrchestration(mockGraphQlApi, sfnUtils, notificationUtils, keycloakConfigurations, config)(Logger(mockLogger)).orchestrate(event).unsafeRunSync()
    result.consignmentId.get shouldBe consignmentId
    result.success shouldBe true
    result.error shouldBe None

    verify(mockLogger).error(
      s"TransferError: consignmentId: Some($consignmentId), errorCode: AGGREGATE_PROCESSING.CompletedWithIssues, errorMessage: One or more assets failed to process."
    )

    verify(keycloakConfigurations).userDetails(userId.toString)
    verify(sfnUtils, never).startExecution(
      any[String],
      any[BackendChecksInput],
      any[Option[String]]
    )(any[Encoder[BackendChecksInput]])

    verify(mockGraphQlApi).updateState(consignmentId, UploadType, FailedValue, Some(userId))
    verify(mockGraphQlApi).getConsignmentDetails(consignmentId)

    verify(notificationUtils).publishUploadEvent(snsArgCaptor.capture())
    snsArgCaptor.getValue.userEmail shouldBe userEmail
    snsArgCaptor.getValue.userId shouldBe userId.toString
    snsArgCaptor.getValue.consignmentId shouldBe consignmentId.toString
    snsArgCaptor.getValue.status shouldBe "Failed"
    snsArgCaptor.getValue.transferringBodyName shouldBe transferringBody
    snsArgCaptor.getValue.consignmentReference shouldBe consignmentRef
    snsArgCaptor.getValue.assetSource shouldBe assetSource.id
  }

  "orchestrate" should "return a non-successful result when the orchestration event is not of an expected class" in {
    case class SomeRandomClass()
    val mockLogger = mock[UnderlyingLogger]
    val mockGraphQlApi = mock[GraphQlApi]
    val sfnUtils = mock[StepFunctionUtils]
    val notificationUtils = mock[NotificationsClient]
    val keycloakConfigurations = mock[KeycloakClient]
    val config = ConfigFactory.load()

    when(mockLogger.isErrorEnabled()).thenReturn(true)

    val orchestrator = new TransferOrchestration(mockGraphQlApi, sfnUtils, notificationUtils, keycloakConfigurations, config)(Logger(mockLogger))

    val result = orchestrator.orchestrate(SomeRandomClass()).unsafeRunSync()
    result.consignmentId shouldBe None
    result.success shouldBe false
    result.error.get.consignmentId shouldBe None
    result.error.get.errorCode shouldBe "ORCHESTRATION.EVENT.INVALID"
    result.error.get.errorMessage shouldBe "Unrecognized orchestration event: uk.gov.nationalarchives.aggregate.processing.modules.orchestration.TransferOrchestrationSpec$SomeRandomClass$1"

    verify(sfnUtils, never).startExecution(
      any[String],
      any[BackendChecksInput],
      any[Option[String]]
    )(any[Encoder[BackendChecksInput]])

    verify(mockGraphQlApi, never).updateState(any[UUID], any[StatusType], any[StatusValue], any[Option[UUID]])

    verify(mockLogger).error(
      s"TransferError: consignmentId: None, errorCode: ORCHESTRATION.EVENT.INVALID, errorMessage: Unrecognized orchestration event: uk.gov.nationalarchives.aggregate.processing.modules.orchestration.TransferOrchestrationSpec$$SomeRandomClass$$1"
    )
  }

  "orchestrate" should "log an error when triggering the backend checks step function fails" in {
    val mockLogger = mock[UnderlyingLogger]
    val mockGraphQlApi = mock[GraphQlApi]
    val sfnUtils = mock[StepFunctionUtils]
    val notificationUtils = mock[NotificationsClient]
    val keycloakConfigurations = mock[KeycloakClient]
    val config = ConfigFactory.load()

    val arnCaptor: ArgumentCaptor[String] =
      ArgumentCaptor.forClass(classOf[String])
    val sfnInputCaptor: ArgumentCaptor[BackendChecksInput] =
      ArgumentCaptor.forClass(classOf[BackendChecksInput])
    val nameCaptor: ArgumentCaptor[Option[String]] =
      ArgumentCaptor.forClass(classOf[Option[String]])

    when(mockLogger.isErrorEnabled()).thenReturn(true)
    when(mockGraphQlApi.updateState(any[UUID], any[StatusType], any[StatusValue], any[Option[UUID]])).thenReturn(IO(Some(1)))
    when(mockGraphQlApi.getConsignmentDetails(consignmentId)).thenReturn(consignmentDetailsResponseStub)
    when(keycloakConfigurations.userDetails(userId.toString)).thenReturn(Future.successful(UserDetails(userEmail, "test", "test")))

    when(
      sfnUtils.startExecution(
        any[String],
        any[BackendChecksInput],
        any[Option[String]]
      )(any[Encoder[BackendChecksInput]])
    ).thenReturn(IO.raiseError(new RuntimeException("Step function failed")))

    when(notificationUtils.publishUploadEvent(any[NotificationsClient.UploadEvent])).thenReturn(IO.pure(PublishResponse.builder.build()))

    val event = AggregateProcessingEvent(assetSource, userId, consignmentId, processingErrors = false, suppliedMetadata = false)

    new TransferOrchestration(mockGraphQlApi, sfnUtils, notificationUtils, keycloakConfigurations, config)(Logger(mockLogger)).orchestrate(event).unsafeRunSync()

    verify(keycloakConfigurations).userDetails(userId.toString)
    verify(sfnUtils, times(1)).startExecution(any[String], any, any[Option[String]])(any())
    verify(sfnUtils).startExecution(
      arnCaptor.capture(),
      sfnInputCaptor.capture(),
      nameCaptor.capture()
    )(any[Encoder[BackendChecksInput]])

    arnCaptor.getValue shouldBe config.getString("sfn.backendChecksArn")

    sfnInputCaptor.getValue shouldBe BackendChecksInput(
      consignmentId.toString,
      Some(s"$userId/sharepoint/$consignmentId/records")
    )

    verify(mockGraphQlApi).updateState(consignmentId, UploadType, CompletedValue, Some(userId))
    verify(mockGraphQlApi).getConsignmentDetails(consignmentId)
    nameCaptor.getValue shouldBe Some(s"transfer_service_$consignmentId")
    verify(mockLogger).error(s"Step function failed")
  }

  "orchestrate" should "log an error when consignment in incorrect state" in {
    val mockLogger = mock[UnderlyingLogger]
    val mockGraphQlApi = mock[GraphQlApi]
    val sfnUtils = mock[StepFunctionUtils]
    val notificationUtils = mock[NotificationsClient]
    val keycloakConfigurations = mock[KeycloakClient]
    val config = ConfigFactory.load()
    val snsArgCaptor: ArgumentCaptor[UploadEvent] = ArgumentCaptor.forClass(classOf[UploadEvent])

    when(mockLogger.isInfoEnabled()).thenReturn(true)
    when(mockLogger.isErrorEnabled()).thenReturn(true)
    when(mockGraphQlApi.updateState(any[UUID], any[StatusType], any[StatusValue], any[Option[UUID]]))
      .thenReturn(IO.raiseError(StateChangeException("state change error")))
    when(mockGraphQlApi.getConsignmentDetails(consignmentId)).thenReturn(consignmentDetailsResponseStub)
    when(sfnUtils.startExecution(any[String], any[BackendChecksInput], any[Option[String]])(any[Encoder[BackendChecksInput]]))
      .thenReturn(IO.pure(StartExecutionResponse.builder.build))
    when(keycloakConfigurations.userDetails(userId.toString)).thenReturn(Future.successful(UserDetails(userEmail, "test", "test")))
    when(notificationUtils.publishUploadEvent(any[NotificationsClient.UploadEvent])).thenReturn(IO.pure(PublishResponse.builder.build()))

    val event = AggregateProcessingEvent(assetSource, userId, consignmentId, processingErrors = false, suppliedMetadata = false)

    val result = new TransferOrchestration(mockGraphQlApi, sfnUtils, notificationUtils, keycloakConfigurations, config)(Logger(mockLogger)).orchestrate(event).unsafeRunSync()
    result.consignmentId.get shouldBe consignmentId
    result.success shouldBe false
    result.error shouldBe None

    verify(mockLogger).error(s"Failed to update upload state for consignment $consignmentId", StateChangeException("state change error"))

    verify(mockGraphQlApi).updateState(consignmentId, UploadType, CompletedValue, Some(userId))
    verify(mockGraphQlApi).getConsignmentDetails(consignmentId)

    verify(keycloakConfigurations).userDetails(userId.toString)
    verify(sfnUtils, never).startExecution(any[String], any, any[Option[String]])(any())

    verify(notificationUtils).publishUploadEvent(snsArgCaptor.capture())
    snsArgCaptor.getValue.userEmail shouldBe userEmail
    snsArgCaptor.getValue.userId shouldBe userId.toString
    snsArgCaptor.getValue.consignmentId shouldBe consignmentId.toString
    snsArgCaptor.getValue.status shouldBe FailedValue.value
    snsArgCaptor.getValue.transferringBodyName shouldBe transferringBody
    snsArgCaptor.getValue.consignmentReference shouldBe consignmentRef
    snsArgCaptor.getValue.assetSource shouldBe assetSource.id
  }
}
