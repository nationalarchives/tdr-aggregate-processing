package uk.gov.nationalarchives.aggregate.processing.persistence

import cats.effect.IO
import cats.implicits.catsSyntaxOptionId
import com.typesafe.scalalogging.Logger
import graphql.codegen.AddConsignmentStatus.{addConsignmentStatus => acs}
import graphql.codegen.AddFilesAndMetadata.{addFilesAndMetadata => afm}
import graphql.codegen.GetConsignment.{getConsignment => gc}
import graphql.codegen.GetConsignmentStatus.getConsignmentStatus.GetConsignment.ConsignmentStatuses
import graphql.codegen.GetConsignmentStatus.{getConsignmentStatus => getStatus}
import graphql.codegen.UpdateClientSideDraftMetadataFileName.{updateClientSideDraftMetadataFileName => ucsdmfn}
import graphql.codegen.UpdateConsignmentStatus.{updateConsignmentStatus => ucs}
import graphql.codegen.UpdateParentFolder.{updateParentFolder => upf}
import graphql.codegen.types.{AddFileAndMetadataInput, ConsignmentStatusInput, UpdateClientSideDraftMetadataFileNameInput, UpdateParentFolderInput}
import sttp.client3.{HttpURLConnectionBackend, Identity, SttpBackend, SttpBackendOptions}
import uk.gov.nationalarchives.aggregate.processing.config.ApplicationConfig._
import uk.gov.nationalarchives.tdr.GraphQLClient
import uk.gov.nationalarchives.tdr.common.utils.statecontrol.{CurrentState, StateChangeException, TransferState, ValidStateChange}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusTypes.StatusType
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues.StatusValue
import uk.gov.nationalarchives.tdr.keycloak.{KeycloakUtils, TdrKeycloakDeployment}

import java.util.UUID
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

class GraphQlApi(
    keycloak: KeycloakUtils,
    updateConsignmentStatusClient: GraphQLClient[ucs.Data, ucs.Variables],
    addConsignmentStatusClient: GraphQLClient[acs.Data, acs.Variables],
    addFilesAndMetadataClient: GraphQLClient[afm.Data, afm.Variables],
    getConsignmentClient: GraphQLClient[gc.Data, gc.Variables],
    updateParentFolderClient: GraphQLClient[upf.Data, upf.Variables],
    updateDraftMetadataFileNameClient: GraphQLClient[ucsdmfn.Data, ucsdmfn.Variables],
    consignmentStateClient: GraphQLClient[getStatus.Data, getStatus.Variables]
)(implicit
    logger: Logger,
    keycloakDeployment: TdrKeycloakDeployment,
    backend: SttpBackend[Identity, Any]
) {
  implicit class FutureUtils[T](f: Future[T]) {
    def toIO: IO[T] = IO.fromFuture(IO(f))
  }

  private val clientSecret = getClientSecret()

  private def checkState(consignmentId: UUID, statusType: StatusType, statusValue: StatusValue): IO[Either[StateChangeException, ValidStateChange]] = {
    for {
      statuses <- consignmentState(consignmentId)
      result <- IO {
        TransferState(statusType)
          .checkStateChange(statusValue, CurrentState(consignmentId, statuses))
      }
    } yield result
  }

  private def consignmentState(consignmentId: UUID): IO[List[ConsignmentStatuses]] = {
    for {
      token <- keycloak.serviceAccountToken(authClientId, clientSecret).toIO
      consignmentState <- consignmentStateClient.getResult(token, getStatus.document, getStatus.Variables(consignmentId).some).toIO
      stateData <- IO.fromOption(consignmentState.data)(new RuntimeException(s"Failed to retrieve state for consignment: $consignmentId"))
    } yield stateData.getConsignment.get.consignmentStatuses
  }

  private def updateConsignmentStatus(consignmentStatusInput: ConsignmentStatusInput): IO[Option[Int]] = {
    val consignmentId = consignmentStatusInput.consignmentId

    logger.info("Updating consignment status: " + consignmentStatusInput.statusType + " for consignment: " + consignmentId)
    for {
      token <- keycloak.serviceAccountToken(authClientId, clientSecret).toIO
      result <- updateConsignmentStatusClient.getResult(token, ucs.document, ucs.Variables(consignmentStatusInput).some).toIO
      data <- IO.fromOption(result.data)(throw new RuntimeException(s"Unable to update consignment status: $consignmentId"))
    } yield data.updateConsignmentStatus
  }

  def addState(consignmentId: UUID, statusType: StatusType, statusValue: StatusValue, userIdOverride: Option[UUID]): IO[acs.AddConsignmentStatus] = for {
    stateValid <- checkState(consignmentId, statusType, statusValue)
    result <- stateValid.fold(
      err => IO.raiseError(err),
      _ => addConsignmentStatus(ConsignmentStatusInput(consignmentId, statusType.id, Some(statusValue.value), userIdOverride, None))
    )
  } yield result

  def updateState(consignmentId: UUID, statusType: StatusType, statusValue: StatusValue, userIdOverride: Option[UUID]): IO[Option[Int]] = for {
    stateValid <- checkState(consignmentId, statusType, statusValue)
    result <- stateValid.fold(
      err => IO.raiseError(err),
      _ => updateConsignmentStatus(ConsignmentStatusInput(consignmentId, statusType.id, Some(statusValue.value), userIdOverride, None))
    )
  } yield result

  def addConsignmentStatus(consignmentStatusInput: ConsignmentStatusInput): IO[acs.AddConsignmentStatus] = {
    val consignmentId = consignmentStatusInput.consignmentId

    logger.info("Adding consignment status: " + consignmentStatusInput.statusType + " for consignment: " + consignmentId)
    for {
      token <- keycloak.serviceAccountToken(authClientId, clientSecret).toIO
      result <- addConsignmentStatusClient.getResult(token, acs.document, acs.Variables(consignmentStatusInput).some).toIO
      data <- IO.fromOption(result.data)(throw new RuntimeException(s"Unable to add consignment status: $consignmentId"))
    } yield data.addConsignmentStatus
  }

  def addClientSideMetadata(addFileAndMetadataInput: AddFileAndMetadataInput): IO[List[afm.AddFilesAndMetadata]] = {
    val consignmentId = addFileAndMetadataInput.consignmentId

    logger.info(s"Add client side metadata for consignment: $consignmentId")
    for {
      token <- keycloak.serviceAccountToken(authClientId, clientSecret).toIO
      result <- addFilesAndMetadataClient.getResult(token, afm.document, afm.Variables(addFileAndMetadataInput).some).toIO
      data <- IO.fromOption(result.data)(throw new RuntimeException(s"Unable to add client side metadata: $consignmentId"))
    } yield data.addFilesAndMetadata
  }

  def getConsignmentDetails(consignmentId: UUID): IO[Option[gc.GetConsignment]] = {
    logger.info(s"Getting consignment details for consignment: $consignmentId")
    for {
      token <- keycloak.serviceAccountToken(authClientId, clientSecret).toIO
      result <- getConsignmentClient.getResult(token, gc.document, gc.Variables(consignmentId).some).toIO
      data <- IO.fromOption(result.data)(throw new RuntimeException(s"Unable to get consignment details for consignment: $consignmentId"))
    } yield data.getConsignment
  }

  def addParentFolder(updateParentFolderInput: UpdateParentFolderInput): IO[Option[Int]] = {
    val consignmentId = updateParentFolderInput.consignmentId

    logger.info(s"Add parent folder for consignment: $consignmentId")
    for {
      token <- keycloak.serviceAccountToken(authClientId, clientSecret).toIO
      result <- updateParentFolderClient.getResult(token, upf.document, upf.Variables(updateParentFolderInput).some).toIO
      data <- IO.fromOption(result.data)(throw new RuntimeException(s"Unable to add parent folder: $consignmentId"))
    } yield data.updateParentFolder
  }

  def addDraftMetadataFileName(consignmentId: UUID, fileName: String): IO[Option[Int]] = {
    logger.info(s"Add draft metadata file name for consignment: $consignmentId")

    val input = UpdateClientSideDraftMetadataFileNameInput(consignmentId, fileName)
    for {
      token <- keycloak.serviceAccountToken(authClientId, clientSecret).toIO
      result <- updateDraftMetadataFileNameClient.getResult(token, ucsdmfn.document, ucsdmfn.Variables(input).some).toIO
      data <- IO.fromOption(result.data)(throw new RuntimeException(s"Unable to add draft metadata file name: $consignmentId"))
    } yield data.updateClientSideDraftMetadataFileName
  }
}

object GraphQlApi {
  implicit val backend: SttpBackend[Identity, Any] = HttpURLConnectionBackend(options = SttpBackendOptions.connectionTimeout(graphqlApiRequestTimeOut))
  implicit val keycloakDeployment: TdrKeycloakDeployment = TdrKeycloakDeployment(authUrl, "tdr", timeToLiveSecs)
  private val keycloakUtils = new KeycloakUtils()
  private val updateConsignmentStatusClient = new GraphQLClient[ucs.Data, ucs.Variables](graphQlApiUrl)
  private val addConsignmentStatusClient = new GraphQLClient[acs.Data, acs.Variables](graphQlApiUrl)
  private val addFilesAndMetadataClient = new GraphQLClient[afm.Data, afm.Variables](graphQlApiUrl)
  private val getConsignmentClient = new GraphQLClient[gc.Data, gc.Variables](graphQlApiUrl)
  private val updateParentFolderClient = new GraphQLClient[upf.Data, upf.Variables](graphQlApiUrl)
  private val updateDraftMetadataFileNameClient = new GraphQLClient[ucsdmfn.Data, ucsdmfn.Variables](graphQlApiUrl)
  private val getConsignmentStatusClient = new GraphQLClient[getStatus.Data, getStatus.Variables](graphQlApiUrl)

  val logger = Logger[GraphQlApi]

  def apply()(implicit
      backend: SttpBackend[Identity, Any],
      keycloakDeployment: TdrKeycloakDeployment
  ) = new GraphQlApi(
    keycloakUtils,
    updateConsignmentStatusClient,
    addConsignmentStatusClient,
    addFilesAndMetadataClient,
    getConsignmentClient,
    updateParentFolderClient,
    updateDraftMetadataFileNameClient,
    getConsignmentStatusClient
  )(
    logger,
    keycloakDeployment,
    backend
  )
}
