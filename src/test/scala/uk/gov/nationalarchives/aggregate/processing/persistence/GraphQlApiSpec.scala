package uk.gov.nationalarchives.aggregate.processing.persistence

import cats.effect.unsafe.implicits.global
import com.nimbusds.oauth2.sdk.token.BearerAccessToken
import com.typesafe.scalalogging.Logger
import graphql.codegen.AddConsignmentStatus.{addConsignmentStatus => acs}
import graphql.codegen.AddFilesAndMetadata.{addFilesAndMetadata => afm}
import graphql.codegen.GetConsignment.{getConsignment => gc}
import graphql.codegen.GetConsignmentStatus.{getConsignmentStatus => getStatus}
import graphql.codegen.UpdateClientSideDraftMetadataFileName.{updateClientSideDraftMetadataFileName => ucsdmfn}
import graphql.codegen.UpdateConsignmentStatus.{updateConsignmentStatus => ucs}
import graphql.codegen.UpdateParentFolder.{updateParentFolder => upf}
import graphql.codegen.types.{AddFileAndMetadataInput, ClientSideMetadataInput, ConsignmentStatusInput, UpdateParentFolderInput}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.MockitoSugar.{doAnswer, mock, times, verify, when}
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper
import org.slf4j.{Logger => UnderlyingLogger}
import sangria.ast.Document
import sttp.client3.{HttpURLConnectionBackend, Identity, SttpBackend}
import uk.gov.nationalarchives.aggregate.processing.ExternalServiceSpec
import uk.gov.nationalarchives.aggregate.processing.config.ApplicationConfig.graphQlApiUrl
import uk.gov.nationalarchives.tdr.keycloak.{KeycloakUtils, TdrKeycloakDeployment}
import uk.gov.nationalarchives.tdr.{GraphQLClient, GraphQlResponse}

import java.util.UUID
import scala.concurrent.{ExecutionContextExecutor, Future}
import scala.reflect.ClassTag

class GraphQlApiSpec extends ExternalServiceSpec {
  private val keycloak = mock[KeycloakUtils]

  implicit val tdrKeycloakDeployment: TdrKeycloakDeployment = TdrKeycloakDeployment("authUrl", "realm", 60)
  implicit val executionContext: ExecutionContextExecutor = scala.concurrent.ExecutionContext.global
  implicit val backend: SttpBackend[Identity, Any] = HttpURLConnectionBackend()

  private val updateConsignmentStatusClient = mock[GraphQLClient[ucs.Data, ucs.Variables]]
  private val addConsignmentStatusClient = mock[GraphQLClient[acs.Data, acs.Variables]]
  private val addFilesAndMetadataClient = mock[GraphQLClient[afm.Data, afm.Variables]]
  private val getConsignmentClient = mock[GraphQLClient[gc.Data, gc.Variables]]
  private val updateParentFolderClient = mock[GraphQLClient[upf.Data, upf.Variables]]
  private val updateDraftMetadataFileNameClient = mock[GraphQLClient[ucsdmfn.Data, ucsdmfn.Variables]]
  private val getConsignmentStatusClient = mock[GraphQLClient[getStatus.Data, getStatus.Variables]]

  "addClientSideMetadata" should "add client side metadata with the given arguments" in {
    val mockLogger = mock[UnderlyingLogger]
    val mockApiResponse = List[afm.AddFilesAndMetadata]()

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val inputVariablesCaptor: ArgumentCaptor[Option[afm.Variables]] = ArgumentCaptor.forClass(classOf[Option[afm.Variables]])

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[afm.Data](Option(afm.Data(mockApiResponse)), Nil)))
      .when(addFilesAndMetadataClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], inputVariablesCaptor.capture())(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    val clientSideMetadataInput = List(ClientSideMetadataInput("original-path", "checksome", 1L, 2L, "match-id"))
    val input = AddFileAndMetadataInput(consignmentId, clientSideMetadataInput, None, Some(overrideUserId))

    api.addClientSideMetadata(input).unsafeRunSync()
    val inputArgs = inputVariablesCaptor.getValue.get.input
    inputArgs.consignmentId shouldBe consignmentId
    inputArgs.metadataInput shouldBe clientSideMetadataInput
    inputArgs.userIdOverride.get shouldBe overrideUserId
    inputArgs.emptyDirectories shouldBe None

    verify(mockLogger).info("Add client side metadata for consignment: {}", consignmentId)
    verify(mockLogger, times(0)).isErrorEnabled
  }

  "addClientSideMetadata" should "throw an error when fails to update" in {
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val mockLogger = mock[UnderlyingLogger]

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[afm.Data](None, Nil)))
      .when(addFilesAndMetadataClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], any[Option[afm.Variables]])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    val input = AddFileAndMetadataInput(consignmentId, Nil, None, Some(overrideUserId))

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )

    val exception = intercept[RuntimeException] {
      api.addClientSideMetadata(input).unsafeRunSync()
    }

    verify(mockLogger).info("Add client side metadata for consignment: {}", consignmentId)
    exception.getMessage shouldBe s"Unable to add client side metadata: $consignmentId"
  }

  "updateConsignmentStatus" should "update the consignment status with the given arguments" in {
    val mockLogger = mock[UnderlyingLogger]

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val inputVariablesCaptor: ArgumentCaptor[Option[ucs.Variables]] = ArgumentCaptor.forClass(classOf[Option[ucs.Variables]])

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[ucs.Data](Option(ucs.Data(Some(1))), Nil)))
      .when(updateConsignmentStatusClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], inputVariablesCaptor.capture())(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    api.updateConsignmentStatus(ConsignmentStatusInput(consignmentId, "Upload", Some("Completed"), Some(overrideUserId), None)).unsafeRunSync()
    val inputArgs = inputVariablesCaptor.getValue.get.updateConsignmentStatusInput
    inputArgs.consignmentId shouldBe consignmentId
    inputArgs.statusType shouldBe "Upload"
    inputArgs.statusValue.get shouldBe "Completed"
    inputArgs.userIdOverride.get shouldBe overrideUserId

    verify(mockLogger).info(s"Updating consignment status: Upload for consignment: $consignmentId")
    verify(mockLogger, times(0)).isErrorEnabled
  }

  "updateConsignmentStatus" should "throw an error when fails to update" in {
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val mockLogger = mock[UnderlyingLogger]

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[ucs.Data](None, Nil)))
      .when(updateConsignmentStatusClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], any[Option[ucs.Variables]])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )

    val exception = intercept[RuntimeException] {
      api.updateConsignmentStatus(ConsignmentStatusInput(consignmentId, "Upload", Some("Completed"), Some(overrideUserId), None)).unsafeRunSync()
    }

    verify(mockLogger).info(s"Updating consignment status: Upload for consignment: $consignmentId")
    exception.getMessage shouldBe s"Unable to update consignment status: $consignmentId"
  }

  "getConsignmentDetails" should "return details for a consignment given a consignment id" in {
    val mockLogger = mock[UnderlyingLogger]

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val inputVariablesCaptor: ArgumentCaptor[Option[gc.Variables]] = ArgumentCaptor.forClass(classOf[Option[gc.Variables]])

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() =>
      Future(GraphQlResponse[gc.Data](Option(gc.Data(Some(gc.GetConsignment(overrideUserId, None, None, "consignmentRef", None, None, Some("transferringBody"), Nil)))), Nil))
    )
      .when(getConsignmentClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], inputVariablesCaptor.capture())(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    api.getConsignmentDetails(consignmentId).unsafeRunSync()
    val inputArgs = inputVariablesCaptor.getValue.get.consignmentId
    inputArgs shouldBe consignmentId

    verify(mockLogger).info(s"Getting consignment details for consignment: {}", consignmentId)
    verify(mockLogger, times(0)).isErrorEnabled
  }

  "getConsignmentDetails" should "throw an error when getting consignment fails" in {
    val mockLogger = mock[UnderlyingLogger]

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )
    val consignmentId = UUID.randomUUID()
    val inputVariablesCaptor: ArgumentCaptor[Option[gc.Variables]] = ArgumentCaptor.forClass(classOf[Option[gc.Variables]])

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[gc.Data](None, Nil)))
      .when(getConsignmentClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], inputVariablesCaptor.capture())(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    val exception = intercept[RuntimeException] {
      api.getConsignmentDetails(consignmentId).unsafeRunSync()
    }
    val inputArgs = inputVariablesCaptor.getValue.get.consignmentId
    inputArgs shouldBe consignmentId

    verify(mockLogger).info(s"Getting consignment details for consignment: {}", consignmentId)
    exception.getMessage shouldBe s"Unable to get consignment details for consignment: $consignmentId"
  }

  "addParentFolder" should "add parent folder with the given arguments" in {
    val mockLogger = mock[UnderlyingLogger]

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val parentFolder = "parentFolder"
    val inputVariablesCaptor: ArgumentCaptor[Option[upf.Variables]] = ArgumentCaptor.forClass(classOf[Option[upf.Variables]])

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[upf.Data](Option(upf.Data(Some(1))), Nil)))
      .when(updateParentFolderClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], inputVariablesCaptor.capture())(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    val input = UpdateParentFolderInput(consignmentId, parentFolder, Some(overrideUserId))
    api.addParentFolder(input).unsafeRunSync()
    val inputArgs = inputVariablesCaptor.getValue.get.updateParentFolderInput
    inputArgs.consignmentId shouldBe consignmentId
    inputArgs.parentFolder shouldBe parentFolder

    verify(mockLogger).info("Add parent folder for consignment: {}", consignmentId)
    verify(mockLogger, times(0)).isErrorEnabled
  }

  "addParentFolder" should "throw an error when fails to update" in {
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val parentFolder = "parent/folder/path"
    val mockLogger = mock[UnderlyingLogger]

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[upf.Data](None, Nil)))
      .when(updateParentFolderClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], any[Option[upf.Variables]])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    val input = UpdateParentFolderInput(consignmentId, parentFolder, Some(overrideUserId))

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )

    val exception = intercept[RuntimeException] {
      api.addParentFolder(input).unsafeRunSync()
    }

    verify(mockLogger).info("Add parent folder for consignment: {}", consignmentId)
    exception.getMessage shouldBe s"Unable to add parent folder: $consignmentId"
  }

  "addDraftMetadataFileName" should "add draft metadata file name with the given arguments" in {
    val mockLogger = mock[UnderlyingLogger]

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val fileName = "draft-metadata.csv"
    val inputVariablesCaptor: ArgumentCaptor[Option[ucsdmfn.Variables]] = ArgumentCaptor.forClass(classOf[Option[ucsdmfn.Variables]])

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[ucsdmfn.Data](Option(ucsdmfn.Data(Some(1))), Nil)))
      .when(updateDraftMetadataFileNameClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], inputVariablesCaptor.capture())(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    api.addDraftMetadataFileName(consignmentId, fileName).unsafeRunSync()
    val inputArgs = inputVariablesCaptor.getValue.get.updateClientSideDraftMetadataFileNameInput
    inputArgs.consignmentId shouldBe consignmentId
    inputArgs.clientSideDraftMetadataFileName shouldBe fileName

    verify(mockLogger).info("Add draft metadata file name for consignment: {}", consignmentId)
    verify(mockLogger, times(0)).isErrorEnabled
  }

  "addDraftMetadataFileName" should "throw an error when fails to update" in {
    val consignmentId = UUID.randomUUID()
    val overrideUserId = UUID.randomUUID()
    val parentFolder = "parent/folder/path"
    val mockLogger = mock[UnderlyingLogger]

    when(mockLogger.isInfoEnabled()).thenReturn(true)

    doAnswer(() => Future(new BearerAccessToken("token")))
      .when(keycloak)
      .serviceAccountToken[Identity](any[String], any[String])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]], any[TdrKeycloakDeployment])

    doAnswer(() => Future(GraphQlResponse[upf.Data](None, Nil)))
      .when(updateDraftMetadataFileNameClient)
      .getResult[Identity](any[BearerAccessToken], any[Document], any[Option[ucsdmfn.Variables]])(any[SttpBackend[Identity, Any]], any[ClassTag[Identity[_]]])

    val input = UpdateParentFolderInput(consignmentId, parentFolder, Some(overrideUserId))

    val api = new GraphQlApi(
      keycloak,
      updateConsignmentStatusClient,
      addConsignmentStatusClient,
      addFilesAndMetadataClient,
      getConsignmentClient,
      updateParentFolderClient,
      updateDraftMetadataFileNameClient,
      getConsignmentStatusClient
    )(
      Logger(mockLogger),
      tdrKeycloakDeployment,
      backend
    )

    val exception = intercept[RuntimeException] {
      api.addDraftMetadataFileName(consignmentId, "file-name").unsafeRunSync()
    }

    verify(mockLogger).info("Add draft metadata file name for consignment: {}", consignmentId)
    exception.getMessage shouldBe s"Unable to add draft metadata file name: $consignmentId"
  }
}
