package uk.gov.nationalarchives.aggregate.processing

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock._
import com.github.tomakehurst.wiremock.stubbing.{Scenario, StubMapping}
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusTypes.AssetProcessingType
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues.{CompletedValue, InProgressValue, StatusValue}

import java.util.UUID
import scala.jdk.CollectionConverters.MapHasAsJava

class ExternalServiceSpec extends AnyFlatSpec with BeforeAndAfterEach with BeforeAndAfterAll with ScalaFutures {
  override implicit def patienceConfig: PatienceConfig =
    PatienceConfig(timeout = scaled(Span(5, Seconds)), interval = scaled(Span(100, Millis)))

  val wiremockGraphqlServer = new WireMockServer(9001)
  val wiremockAuthServer = new WireMockServer(9002)
  val wiremockSfnServer = new WireMockServer(9003)
  val wiremockSsmServer = new WireMockServer(9004)
  val wiremockSnsServer = new WireMockServer(9005)
  val wiremockS3 = new WireMockServer(8003)

  val authPath = "/auth/realms/tdr/protocol/openid-connect/token"
  val graphQlPath = "/graphql"
  def graphQlUrl: String = wiremockGraphqlServer.url(graphQlPath)

  def authOkJson(): StubMapping = wiremockAuthServer.stubFor(
    post(urlEqualTo(authPath))
      .willReturn(okJson("""{"access_token": "abcde"}"""))
  )

  def mockGetUserDetails(userId: UUID): StubMapping = wiremockAuthServer.stubFor(
    get(urlEqualTo(s"/auth/admin/realms/tdr/users/$userId")).willReturn(okJson("""
        |{"email": "abcde",
        | "firstName": "abcde",
        |  "lastName":  "abcde"
        |  }
        |""".stripMargin))
  )

  def setupSsmServer(): Unit = {
    wiremockSsmServer
      .stubFor(
        post(urlEqualTo("/"))
          .willReturn(okJson("{\"Parameter\":{\"Name\":\"string\",\"Value\":\"string\"}}"))
      )
  }

  def mockSnsResponseOk(): StubMapping = {
    wiremockSnsServer.stubFor(post(urlEqualTo("/")).willReturn(aResponse().withStatus(200)))
  }

  override def beforeAll(): Unit = {
    wiremockAuthServer.start()
    wiremockGraphqlServer.start()
    wiremockS3.start()
    wiremockSfnServer.start()
    wiremockSsmServer.start()
    wiremockSnsServer.start()
  }

  override def afterAll(): Unit = {
    wiremockAuthServer.stop()
    wiremockGraphqlServer.stop()
    wiremockS3.stop()
    wiremockSfnServer.stop()
    wiremockSsmServer.stop()
    wiremockSnsServer.stop()
  }

  override def beforeEach(): Unit = {
    setupSsmServer()
    wiremockGraphqlServer.resetScenarios()
  }

  override def afterEach(): Unit = {
    wiremockAuthServer.resetAll()
    wiremockGraphqlServer.resetAll()
    wiremockS3.resetAll()
    wiremockSfnServer.resetAll()
    wiremockSsmServer.resetAll()
    wiremockSnsServer.resetAll()
  }

  def mockGraphQlAddFilesAndMetadataResponse: StubMapping = wiremockGraphqlServer.stubFor(
    post(urlEqualTo(graphQlPath))
      .withRequestBody(containing("addFilesAndMetadata"))
      .willReturn(okJson("""{"data": {"addFilesAndMetadata": [{"fileId": "8b5bae20-5f12-11eb-ae93-0242ac130002", "matchId": "1"}]}}""".stripMargin))
  )

  def mockGraphQlUpdateConsignmentStatusResponse: StubMapping = wiremockGraphqlServer.stubFor(
    post(urlEqualTo(graphQlPath))
      .withRequestBody(containing("updateConsignmentStatus"))
      .willReturn(okJson("""{"data": {"updateConsignmentStatus": 1}}""".stripMargin))
  )

  def mockGraphQlAddConsignmentStatusResponse: StubMapping = wiremockGraphqlServer.stubFor(
    post(urlEqualTo(graphQlPath))
      .withRequestBody(containing("addConsignmentStatus"))
      .willReturn(okJson("""{
                       |"data": {
                       |  "addConsignmentStatus": {
                       |      "consignmentStatusId": "6e3b76c4-1745-4467-8ac5-b4dd736e1b3e",
                       |      "consignmentId": "a8dc972d-58f9-4733-8bb2-4254b89a35f2",
                       |      "statusType": "Upload",
                       |      "value": "Completed",
                       |      "createdDatetime": "2020-01-01T09:00:00Z",
                       |      "modifiedDatetime": null
                       |   }
                       | }
                       |}""".stripMargin))
  )

  def mockGraphQlUpdateDraftMetadataFileNameResponse: StubMapping = wiremockGraphqlServer.stubFor(
    post(urlEqualTo(graphQlPath))
      .withRequestBody(containing("updateClientSideDraftMetadataFileName"))
      .willReturn(okJson("""{"data": {"updateClientSideDraftMetadataFileName": 1}}""".stripMargin))
  )

  val getConsignmentStatusOperation = "(?s).*\\bgetConsignmentStatus\\s*\\(.*"

  def mockGraphQlGetConsignmentStatuses(
      consignmentId: UUID,
      uploadStatusValue: StatusValue = InProgressValue,
      assetProcessingValue: Option[StatusValue]
  ): StubMapping = {

    val userId = UUID.randomUUID()
    val scenarioName = s"Asset processing status for $consignmentId"
    val assetProcessingStarted = "Asset processing started"

    def assetProcessingStatus(value: Option[StatusValue]): String = if (value.isEmpty) ""
    else {
      s""",{
        "consignmentStatusId": "31657058-a8f7-4b1a-b2d7-529d212a7718",
        "consignmentId": "$consignmentId",
        "statusType": "${AssetProcessingType.id}",
        "value": "${value.get.value}",
        "createdDatetime": "2020-01-01T09:00:00Z"
      }"""
    }

    def response(value: String): String = {
      s"""{
         |  "data": {
         |    "getConsignment": {
         |      "consignmentid": "$consignmentId",
         |      "userid": "$userId",
         |      "consignmentReference": "Consignment-Ref",
         |      "transferringBodyName": "transferringBodyName",
         |      "consignmentStatuses": [
         |        {
         |          "consignmentStatusId": "31657058-a8f7-4b1a-b2d7-529d212a7718",
         |          "consignmentId": "$consignmentId",
         |          "statusType": "Upload",
         |          "value": "${uploadStatusValue.value}",
         |          "createdDatetime": "2020-01-01T09:00:00Z"
         |        },
         |        {
         |          "consignmentStatusId": "31657058-a8f7-4b1a-b2d7-529d212a7718",
         |          "consignmentId": "$consignmentId",
         |          "statusType": "ClientChecks",
         |          "value": "${InProgressValue.value}",
         |          "createdDatetime": "2020-01-01T09:00:00Z"
         |        }
         |        $value
         |      ]
         |    }
         |  }
         |}""".stripMargin
    }

    wiremockGraphqlServer.stubFor(
      post(urlEqualTo(graphQlPath))
        .withRequestBody(matching(getConsignmentStatusOperation))
        .withRequestBody(containing(consignmentId.toString))
        .inScenario(scenarioName)
        .whenScenarioStateIs(Scenario.STARTED)
        .willSetStateTo(assetProcessingStarted)
        .willReturn(okJson(response("")))
    )

    wiremockGraphqlServer.stubFor(
      post(urlEqualTo(graphQlPath))
        .withRequestBody(matching(getConsignmentStatusOperation))
        .withRequestBody(containing(consignmentId.toString))
        .inScenario(scenarioName)
        .whenScenarioStateIs(assetProcessingStarted)
        .willReturn(okJson(response(assetProcessingStatus(assetProcessingValue))))
    )
  }

  def mockGraphQlGetConsignmentResponse(
      consignmentId: UUID,
      uploadStatusValue: StatusValue = CompletedValue,
      clientChecksStatusValue: StatusValue = InProgressValue
  ): StubMapping = {
    val getConsignmentOperation = "(?s).*\\bgetConsignment\\s*\\(.*"
    val userId = UUID.randomUUID()

    val getConsignmentResponse: String = {
      s"""{
         |  "data": {
         |    "getConsignment": {
         |      "consignmentid": "$consignmentId",
         |      "userid": "$userId",
         |      "consignmentReference": "Consignment-Ref",
         |      "transferringBodyName": "transferringBodyName",
         |      "consignmentStatuses": [
         |        {
         |          "consignmentStatusId": "31657058-a8f7-4b1a-b2d7-529d212a7718",
         |          "consignmentId": "$consignmentId",
         |          "statusType": "Upload",
         |          "value": "${uploadStatusValue.value}",
         |          "createdDatetime": "2020-01-01T09:00:00Z"
         |        },
         |        {
         |          "consignmentStatusId": "31657058-a8f7-4b1a-b2d7-529d212a7718",
         |          "consignmentId": "$consignmentId",
         |          "statusType": "ClientChecks",
         |          "value": "${clientChecksStatusValue.value}",
         |          "createdDatetime": "2020-01-01T09:00:00Z"
         |        }
         |      ]
         |    }
         |  }
         |}""".stripMargin
    }

    wiremockGraphqlServer.stubFor(
      post(urlEqualTo(graphQlPath))
        .withRequestBody(matching(getConsignmentOperation))
        .withRequestBody(notMatching(getConsignmentStatusOperation))
        .willReturn(okJson(getConsignmentResponse))
    )
  }

  def mockGraphQlUpdateParentFolderResponse: StubMapping =
    wiremockGraphqlServer.stubFor(
      post(urlEqualTo("/graphql"))
        .withRequestBody(containing("updateParentFolder"))
        .willReturn(okJson("""{"data":{"updateParentFolder": 1}}"""))
    )

  def mockGraphQlResponseError: StubMapping = wiremockGraphqlServer.stubFor(
    post(urlEqualTo(graphQlPath))
      .willReturn(aResponse().withStatus(500).withBody("internal server error"))
  )

  def mockS3GetObjectStream(key: String, metadataJsonString: String): StubMapping = {
    val bytes = metadataJsonString.getBytes("UTF-8")
    wiremockS3.stubFor(
      get(urlEqualTo(s"/$key?partNumber=1"))
        .willReturn(aResponse().withStatus(200).withBody(bytes))
    )
  }

  def mockS3GetObjectTagging(key: String): StubMapping = {
    val response = <Tagging>
      <TagSet>
        <Tag>
          <Key>GuardDutyMalwareScanStatus</Key>
          <Value>NO_THREATS_FOUND</Value>
        </Tag>
      </TagSet>
    </Tagging>

    wiremockS3.stubFor(
      get(urlEqualTo(s"/$key?tagging"))
        .willReturn(okXml(response.toString()))
    )
  }

  def mockS3GetObjectStreamError(): StubMapping = {
    wiremockS3.stubFor(
      get(anyUrl())
        .willReturn(aResponse().withStatus(500).withBody("Internal server error"))
    )
  }

  def mockS3PutObject(): StubMapping = {
    wiremockS3.stubFor(
      put(anyUrl()).willReturn(aResponse().withStatus(200))
    )
  }

  def mockS3ListBucketResponse(userId: UUID, consignmentId: UUID, matchIds: List[String], assetSource: String): StubMapping = {
    val params = Map("list-type" -> equalTo("2"), "prefix" -> equalTo(s"$userId/$assetSource/$consignmentId/metadata")).asJava
    val response = <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
      {
      matchIds.map(matchId => <Contents>
          <Key>{userId}/{assetSource}/{consignmentId}/metadata/{matchId}.metadata</Key>
          <LastModified>2009-10-12T17:50:30.000Z</LastModified>
          <ETag>"fba9dede5f27731c9771645a39863328"</ETag>
          <Size>1</Size>
        </Contents>)
    }
    </ListBucketResult>
    wiremockS3.stubFor(
      get(anyUrl())
        .withQueryParams(params)
        .willReturn(okXml(response.toString))
    )
  }

  def mockS3ListBucketResponseEmpty(userId: UUID, consignmentId: UUID, assetSource: String): StubMapping = {
    val params = Map("list-type" -> equalTo("2"), "prefix" -> equalTo(s"$userId/$assetSource/$consignmentId/metadata")).asJava
    val response = <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    </ListBucketResult>
    wiremockS3.stubFor(
      get(anyUrl())
        .withQueryParams(params)
        .willReturn(okXml(response.toString))
    )
  }

  def mockS3ListBucketResponseError(userId: UUID, consignmentId: UUID, assetSource: String): StubMapping = {
    val params = Map("list-type" -> equalTo("2"), "prefix" -> equalTo(s"$userId/$assetSource/$consignmentId/metadata")).asJava
    wiremockS3.stubFor(
      get(anyUrl())
        .withQueryParams(params)
        .willReturn(aResponse().withStatus(500).withBody("Internal server error"))
    )
  }

  def mockS3PutObjectTagging(key: String): StubMapping = {
    wiremockS3.stubFor(
      put(urlEqualTo(s"/$key?tagging"))
        .willReturn(aResponse().withStatus(200))
    )
  }

  def mockSfnResponseOk(): StubMapping = {
    wiremockSfnServer.stubFor(
      post(anyUrl())
        .withRequestBody(containing("stateMachineArn"))
        .willReturn(aResponse().withStatus(200))
    )
  }
}
