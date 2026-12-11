package uk.gov.nationalarchives.aggregate.processing

import com.amazonaws.services.lambda.runtime.Context
import com.amazonaws.services.lambda.runtime.events.SQSEvent
import com.amazonaws.services.lambda.runtime.events.SQSEvent.SQSMessage
import com.github.tomakehurst.wiremock.client.WireMock._
import com.github.tomakehurst.wiremock.stubbing.StubMapping
import org.mockito.MockitoSugar.mock
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper
import org.scalatest.prop.{TableDrivenPropertyChecks, TableFor4}
import uk.gov.nationalarchives.tdr.common.utils.objectkeycontext.AssetSources.{HardDrive, NetworkDrive, SharePoint}
import uk.gov.nationalarchives.tdr.common.utils.objectkeycontext.ObjectCategories.Metadata
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues.{CompletedValue, InProgressValue}

import java.util.UUID
import scala.jdk.CollectionConverters._

class AggregateProcessingLambdaSpec extends ExternalServiceSpec with TableDrivenPropertyChecks with MetadataHelper {
  private val userId: UUID = UUID.randomUUID()
  private val consignmentId: UUID = UUID.randomUUID()
  private val matchId = "match-id"
  private val category: String = Metadata.id
  private def validMessageBody(assetSource: String, consignmentId: UUID): String =
    s"""
    {
      "metadataSourceBucket": "$metadataSourceBucket",
      "metadataSourceObjectPrefix": "$userId/$assetSource/$consignmentId/$category",
      "dataLoadErrors": false,
      "ignoreSiteName": false,
      "loadedNumberOfFiles": 2
    }
    """.stripMargin

  def getMetadataObjectKey(assetSource: String, consignmentId: UUID) =
    s"$userId/$assetSource/$consignmentId/$category/$matchId.metadata"

  def getRecordObjectKey(assetSource: String, consignmentId: UUID) =
    s"$userId/$assetSource/$consignmentId/records/$matchId"

  val assetSources: TableFor4[String, (String, Long, UUID, Option[String], Option[String]) => String, String, String] = Table(
    ("Asset Source", "Metadata Json String", "Expected File Path", "Invalid Supplied Metadata"),
    (
      HardDrive.id.toLowerCase,
      hardDriveMetadataJsonString,
      "content/Retail/Shared Documents/file1.txt",
      """"closure_type": "Open","description": "some kind of description","date_last_modified": "2025-13-45T25:99:99""""
    ),
    (
      NetworkDrive.id.toLowerCase,
      networkDriveJsonString,
      "",
      """"closure_type": "Open","description": "some kind of description","lastModified": "17/02/2026""""
    ),
    (
      SharePoint.id.toLowerCase,
      sharePointMetadataJsonString,
      "",
      """"closure_type": "Open","description": "some kind of description","date_x0020_of_x0020_the_x0020_record": "17/02/2026""""
    )
  )

  forAll(assetSources) { (assetSource, metadataJsonString, expectedFilePath, invalidSuppliedMetadata) =>
    def metadataObjectKey(consignmentId: UUID) = getMetadataObjectKey(assetSource, consignmentId)
    def recordObjectKey(consignmentId: UUID) = getRecordObjectKey(assetSource, consignmentId)

    s"'handleRequest' with asset source $assetSource" should "process all valid messages in SQS event" in {
      val consignmentId1 = UUID.randomUUID()
      val consignmentId2 = UUID.randomUUID()
      val metadata1 = metadataJsonString(matchId, defaultFileSize, consignmentId1, None, None)
      val metadata2 = metadataJsonString(matchId, defaultFileSize, consignmentId2, None, None)
      mockBaseResponses(
        consignmentId1,
        metadataObjectKey(consignmentId1),
        metadata1,
        assetSource,
        recordObjectKey(consignmentId1)
      )
      mockGraphQlGetConsignmentStatuses(consignmentId1, InProgressValue, Some(InProgressValue))
      mockGraphQlGetConsignmentResponse(consignmentId = consignmentId1)

      mockBaseResponses(
        consignmentId2,
        metadataObjectKey(consignmentId2),
        metadata2,
        assetSource,
        recordObjectKey(consignmentId2)
      )
      mockGraphQlGetConsignmentStatuses(consignmentId2, InProgressValue, Some(InProgressValue))
      mockGraphQlGetConsignmentResponse(consignmentId = consignmentId2)

      val mockContext = mock[Context]

      val message1 = new SQSMessage()
      message1.setBody(validMessageBody(assetSource, consignmentId1))
      val message2 = new SQSMessage()
      message2.setBody(validMessageBody(assetSource, consignmentId2))
      val messages: java.util.List[SQSMessage] = List(message1, message2).asJava
      val sqsEvent = new SQSEvent()
      sqsEvent.setRecords(messages)
      new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

      validateGetObjectKeysRequests(consignmentId1, assetSource = assetSource)
      validateGetObjectKeysRequests(consignmentId2, assetSource = assetSource)

      validateMetadataReadRequests(metadataObjectKey = metadataObjectKey(consignmentId1))
      validateMetadataReadRequests(metadataObjectKey = metadataObjectKey(consignmentId2))

      validateGetTaggingRequests(metadataObjectKey(consignmentId1), 2, recordObjectKey(consignmentId1), 0)
      validateGetTaggingRequests(metadataObjectKey(consignmentId2), 2, recordObjectKey(consignmentId2), 0)

      validateTriggerStepFunctionRequests(consignmentId1)
      validateTriggerStepFunctionRequests(consignmentId2)

      validatePutTaggingRequests(metadataObjectKey(consignmentId1), 1, recordObjectKey(consignmentId1), 0, defaultPutTagsBodyXml())
      validatePutTaggingRequests(metadataObjectKey(consignmentId2), 1, recordObjectKey(consignmentId2), 0, defaultPutTagsBodyXml())

      validateErrorBucketPutRequests(consignmentId1, numberOfErrors = 0)
      validateErrorBucketPutRequests(consignmentId2, numberOfErrors = 0)

      validatePublishSnsMessageRequests(numberOfRequests = 2)
      validatePersistenceRequests(16)
      validateErrorBucketPutRequests(consignmentId1, numberOfErrors = 0)
    }

    s"'handleRequest' with asset source $assetSource" should "process all valid messages in SQS event correctly when transfer state incorrect" in {
      val consignmentId = UUID.randomUUID()
      val metadata = metadataJsonString(matchId, defaultFileSize, consignmentId, None, None)
      val incorrectUploadStatusValue: StatusValues.StatusValue = CompletedValue
      mockBaseResponses(consignmentId, metadataObjectKey(consignmentId), metadata, assetSource, recordObjectKey(consignmentId))
      mockGraphQlGetConsignmentResponse(consignmentId = consignmentId)
      mockGraphQlGetConsignmentStatuses(consignmentId, incorrectUploadStatusValue, Some(InProgressValue))
      val mockContext = mock[Context]

      val message = new SQSMessage()
      message.setBody(validMessageBody(assetSource, consignmentId))

      val messages: java.util.List[SQSMessage] = List(message).asJava
      val sqsEvent = new SQSEvent()
      sqsEvent.setRecords(messages)
      new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

      validateGetObjectKeysRequests(consignmentId, assetSource = assetSource)
      validateMetadataReadRequests(numberOfRequests = 0, metadataObjectKey = metadataObjectKey(consignmentId))
      validateNoObjectTagging(metadataObjectKey(consignmentId), recordObjectKey(consignmentId))
      validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
      validatePersistenceRequests(3)
      validatePublishSnsMessageRequests()
      validateErrorBucketPutRequests(consignmentId, numberOfErrors = 2)
      validateGetTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0)
      validatePutTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())
    }

    s"'handleRequest' with asset source $assetSource" should "process request correctly where client side data load errors are present" in {
      val consignmentId = UUID.randomUUID()
      val metadata = metadataJsonString(matchId, defaultFileSize, consignmentId, None, None)
      mockBaseResponses(consignmentId, metadataObjectKey(consignmentId), metadata, assetSource, recordObjectKey(consignmentId))
      mockGraphQlGetConsignmentResponse(consignmentId = consignmentId)
      mockGraphQlGetConsignmentStatuses(consignmentId, InProgressValue, Some(InProgressValue))
      val mockContext = mock[Context]

      val dataLoadErrorsMessageBody: String =
        s"""
          {
            "metadataSourceBucket": "$metadataSourceBucket",
            "metadataSourceObjectPrefix": "$userId/$assetSource/$consignmentId/$category",
            "dataLoadErrors": true,
            "ignoreSiteName": false,
            "loadedNumberOfFiles": 2
          }
          """.stripMargin

      val message = new SQSMessage()
      message.setBody(dataLoadErrorsMessageBody)

      val messages: java.util.List[SQSMessage] = List(message).asJava
      val sqsEvent = new SQSEvent()
      sqsEvent.setRecords(messages)
      new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

      validateGetObjectKeysRequests(consignmentId, assetSource = assetSource)
      validateMetadataReadRequests(numberOfRequests = 0, metadataObjectKey = metadataObjectKey(consignmentId))
      validateNoObjectTagging(metadataObjectKey(consignmentId), recordObjectKey(consignmentId))
      validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
      validatePersistenceRequests(4)
      validatePublishSnsMessageRequests()
      validateErrorBucketPutRequests(consignmentId, numberOfErrors = 2)
      validateGetTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0)
      validatePutTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())
    }

    s"'handleRequest' with asset source $assetSource" should "process request correctly where there is an object count mis-match" in {
      val consignmentId = UUID.randomUUID()
      val metadata = metadataJsonString(matchId, defaultFileSize, consignmentId, None, None)
      mockBaseResponses(consignmentId, metadataObjectKey(consignmentId), metadata, assetSource, recordObjectKey(consignmentId))
      mockGraphQlGetConsignmentResponse(consignmentId = consignmentId)
      mockGraphQlGetConsignmentStatuses(consignmentId, InProgressValue, Some(InProgressValue))
      val mockContext = mock[Context]

      val objectCountErrorsMessageBody: String =
        s"""
          {
            "metadataSourceBucket": "$metadataSourceBucket",
            "metadataSourceObjectPrefix": "$userId/$assetSource/$consignmentId/$category",
            "dataLoadErrors": true,
            "ignoreSiteName": false,
            "loadedNumberOfFiles": 3
          }
          """.stripMargin

      val message = new SQSMessage()
      message.setBody(objectCountErrorsMessageBody)

      val messages: java.util.List[SQSMessage] = List(message).asJava
      val sqsEvent = new SQSEvent()
      sqsEvent.setRecords(messages)
      new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

      validateGetObjectKeysRequests(consignmentId, assetSource = assetSource)
      validateMetadataReadRequests(numberOfRequests = 0, metadataObjectKey = metadataObjectKey(consignmentId))
      validateNoObjectTagging(metadataObjectKey(consignmentId), recordObjectKey(consignmentId))
      validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
      validatePersistenceRequests(4)
      validatePublishSnsMessageRequests()
      validateErrorBucketPutRequests(consignmentId, numberOfErrors = 2)
      validateGetTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0)
      validatePutTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())
    }

    s"'handleRequest' with asset source $assetSource" should "process request correctly when no objects are found for supplied object prefix" in {
      val consignmentId = UUID.randomUUID()
      val metadata = metadataJsonString(matchId, defaultFileSize, consignmentId, None, None)
      mockBaseResponses(consignmentId, metadataObjectKey(consignmentId), metadata, assetSource, recordObjectKey(consignmentId))
      mockS3ListBucketResponseEmpty(userId, consignmentId, assetSource)
      mockGraphQlGetConsignmentResponse(consignmentId = consignmentId)
      mockGraphQlGetConsignmentStatuses(consignmentId, InProgressValue, Some(InProgressValue))
      val mockContext = mock[Context]

      val message = new SQSMessage()
      message.setBody(validMessageBody(assetSource, consignmentId))

      val messages: java.util.List[SQSMessage] = List(message).asJava
      val sqsEvent = new SQSEvent()
      sqsEvent.setRecords(messages)
      new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

      validateGetObjectKeysRequests(consignmentId, assetSource = assetSource)
      validateMetadataReadRequests(numberOfRequests = 0, metadataObjectKey = metadataObjectKey(consignmentId))
      validateNoObjectTagging(metadataObjectKey(consignmentId), recordObjectKey(consignmentId))
      validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
      validatePersistenceRequests(4)
      validatePublishSnsMessageRequests()
      validateErrorBucketPutRequests(consignmentId, numberOfErrors = 2)
      validateGetTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0)
      validatePutTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())
    }

    s"'handleRequest' with asset source $assetSource" should "throw an error for invalid message json" in {
      val consignmentId = UUID.randomUUID()
      val nonJsonMessage = "some string"
      val mockContext = mock[Context]

      val message = new SQSMessage()
      message.setBody(nonJsonMessage)
      val sqsEvent = new SQSEvent()
      sqsEvent.setRecords(List(message).asJava)
      val exception = intercept[IllegalArgumentException] {
        new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)
      }
      exception.getMessage shouldBe "Invalid JSON object: expected json value got 'some s...' (line 1, column 1)"

      validateGetObjectKeysRequests(consignmentId, numberOfRequests = 0, assetSource = assetSource)
      validateMetadataReadRequests(numberOfRequests = 0, metadataObjectKey = metadataObjectKey(consignmentId))
      validateNoObjectTagging(metadataObjectKey(consignmentId), recordObjectKey(consignmentId))
      validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
      validatePersistenceRequests(0)
      validatePublishSnsMessageRequests(numberOfRequests = 0)
      validateErrorBucketPutRequests(consignmentId, numberOfErrors = 0)
      validateGetTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0)
      validatePutTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())
    }

    s"'handleRequest' with asset source $assetSource" should "throw an error for invalid event" in {
      val consignmentId = UUID.randomUUID()
      val mockContext = mock[Context]
      val invalidEventMessage = s"""
            {
              "property": "value"
            }
            """.stripMargin

      val message = new SQSMessage()
      message.setBody(invalidEventMessage)
      val invalidEvent = new SQSEvent()
      invalidEvent.setRecords(List(message).asJava)
      val exception = intercept[IllegalArgumentException] {
        new AggregateProcessingLambda().handleRequest(invalidEvent, mockContext)
      }
      exception.getMessage shouldBe "Invalid event: DecodingFailure at .metadataSourceBucket: Missing required field"

      validateGetObjectKeysRequests(consignmentId, numberOfRequests = 0, assetSource = assetSource)
      validateMetadataReadRequests(numberOfRequests = 0, metadataObjectKey = metadataObjectKey(consignmentId))
      validateNoObjectTagging(metadataObjectKey(consignmentId), recordObjectKey(consignmentId))
      validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
      validatePersistenceRequests(0)
      validatePublishSnsMessageRequests(numberOfRequests = 0)
      validateErrorBucketPutRequests(consignmentId, numberOfErrors = 0)
      validateGetTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0)
      validatePutTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())
    }

    s"'handleRequest' with asset source $assetSource" should "throw an error if supplied metadata fails to process" in {
      val consignmentId = UUID.randomUUID()
      val invalidSuppliedFields = s""""closure_type": "Open","description": "some kind of description",$invalidSuppliedMetadata"""
      val metadata = metadataJsonString(matchId, defaultFileSize, consignmentId, Some(invalidSuppliedFields), None)
      mockBaseResponses(consignmentId, metadataObjectKey(consignmentId), metadata, assetSource, recordObjectKey(consignmentId))
      mockGraphQlGetConsignmentResponse(consignmentId = consignmentId)
      mockGraphQlGetConsignmentStatuses(consignmentId, InProgressValue, Some(InProgressValue))

      val mockContext = mock[Context]

      val validMessageBody: String =
        s"""
            {
              "metadataSourceBucket": "$metadataSourceBucket",
              "metadataSourceObjectPrefix": "$userId/$assetSource/$consignmentId/$category",
              "dataLoadErrors": false,
              "ignoreSiteName": false,
              "loadedNumberOfFiles": 2
            }
            """.stripMargin

      val message = new SQSMessage()
      message.setBody(validMessageBody)
      val messages: java.util.List[SQSMessage] = List(message).asJava
      val sqsEvent = new SQSEvent()
      sqsEvent.setRecords(messages)

      new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

      val numberOfPersistenceRequests = if (assetSource == NetworkDrive.id) 6 else 4

      validateGetObjectKeysRequests(consignmentId, assetSource = assetSource)
      validateMetadataReadRequests(metadataObjectKey = metadataObjectKey(consignmentId))
      validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
      validatePersistenceRequests(numberOfPersistenceRequests)
      validatePublishSnsMessageRequests()
      validateErrorBucketPutRequests(consignmentId, numberOfErrors = 2)

      if (assetSource == NetworkDrive.id.toLowerCase) {
        validateGetTaggingRequests(metadataObjectKey(consignmentId), 2, recordObjectKey(consignmentId), 0)
        validatePutTaggingRequests(metadataObjectKey(consignmentId), 1, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml("CompletedWithIssues"))
      } else {
        validateGetTaggingRequests(metadataObjectKey(consignmentId), 1, recordObjectKey(consignmentId), 0)
        validatePutTaggingRequests(metadataObjectKey(consignmentId), 0, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())
      }
    }

    s"'handleRequest' with asset source $assetSource" should
      "upload a draft-metadata.csv to S3 when supplied metadata present in uploaded metadata" in {
        val consignmentId = UUID.randomUUID()
        val metadata = metadataJsonString(matchId, defaultFileSize, consignmentId, Some(defaultSuppliedFields), None)
        mockBaseResponses(consignmentId, metadataObjectKey(consignmentId), metadata, assetSource, recordObjectKey(consignmentId))
        mockGraphQlGetConsignmentResponse(consignmentId = consignmentId)
        mockGraphQlGetConsignmentStatuses(consignmentId, InProgressValue, Some(InProgressValue))

        val mockContext = mock[Context]

        val validMessageBody: String =
          s"""
            {
              "metadataSourceBucket": "$metadataSourceBucket",
              "metadataSourceObjectPrefix": "$userId/$assetSource/$consignmentId/$category",
              "dataLoadErrors": false,
              "ignoreSiteName": false,
              "loadedNumberOfFiles": 2
            }
            """.stripMargin

        val message = new SQSMessage()
        message.setBody(validMessageBody)
        val messages: java.util.List[SQSMessage] = List(message).asJava
        val sqsEvent = new SQSEvent()
        sqsEvent.setRecords(messages)

        new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

        validateGetObjectKeysRequests(consignmentId, assetSource = assetSource)
        validateMetadataReadRequests(metadataObjectKey = metadataObjectKey(consignmentId))
        validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 2)
        validatePersistenceRequests(11)
        validatePublishSnsMessageRequests()
        validateErrorBucketPutRequests(consignmentId, numberOfErrors = 0)
        validateGetTaggingRequests(metadataObjectKey(consignmentId), 2, recordObjectKey(consignmentId), 0)
        validatePutTaggingRequests(metadataObjectKey(consignmentId), 1, recordObjectKey(consignmentId), 0, defaultPutTagsBodyXml())

        wiremockS3.verify(
          exactly(1),
          putRequestedFor(anyUrl())
            .withUrl(s"/draftMetadataBucket/$consignmentId/draft-metadata.csv")
            .withRequestBody(
              containing(
                "filepath,filename,date last modified,date of the record,description,former reference,closure status,closure start date,closure period,foi exemption code,foi schedule date,is filename closed,alternate filename,is description closed,alternate description,language,translated filename,copyright,copyright details,related material,restrictions on use,evidence provided by,note"
              )
            )
            .withRequestBody(containing(s"$expectedFilePath,file1.txt,2025-07-03,,some kind of description,,Open,,,,,No,,No,,English,,Crown,,,,,"))
        )
      }
  }

  "'handleRequest'" should "handle where no valid assets to process correctly" in {
    val consignmentId = UUID.randomUUID()
    val assetSource = SharePoint.id
    val metadataObjectKey = getMetadataObjectKey(assetSource, consignmentId)
    val recordObjectKey = getRecordObjectKey(assetSource, consignmentId)
    val invalidNameMetadata = s"""{
      "Length": "12",
      "Modified": "2025-07-03T09:19:47Z",
      "FileLeafRef": "thumbs.db",
      "FileRef": "/sites/Retail/Shared Documents/aFolder/thumbs.db",
      "sha256ClientSideChecksum": "1b47903dfdf5f21abeb7b304efb8e801656bff31225f522406f45c21a68eddf2",
      "matchId": "$matchId",
      "transferId": "$consignmentId"
    }""".stripMargin

    val expectedPutTagsRequestXml: String =
      s"""<?xml version="1.0" encoding="UTF-8"?><Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
         |<TagSet><Tag><Key>GuardDutyMalwareScanStatus</Key>
         |<Value>NO_THREATS_FOUND</Value></Tag>
         |<Tag><Key>IGNORE_OBJECT</Key>
         |<Value>TRUE</Value></Tag>
         |</TagSet></Tagging>""".stripMargin.replaceAll("\\n", "")

    mockBaseResponses(consignmentId, metadataObjectKey, invalidNameMetadata, assetSource, recordObjectKey)
    mockS3GetObjectStream(metadataObjectKey, invalidNameMetadata)
    mockGraphQlGetConsignmentResponse(consignmentId = consignmentId)
    mockGraphQlGetConsignmentStatuses(consignmentId, InProgressValue, Some(InProgressValue))

    val mockContext = mock[Context]

    val message = new SQSMessage()
    message.setBody(validMessageBody(assetSource, consignmentId))
    val messages: java.util.List[SQSMessage] = List(message).asJava
    val sqsEvent = new SQSEvent()
    sqsEvent.setRecords(messages)
    new AggregateProcessingLambda().handleRequest(sqsEvent, mockContext)

    validateGetObjectKeysRequests(consignmentId, assetSource = assetSource)
    validateMetadataReadRequests(metadataObjectKey = metadataObjectKey)
    validateTriggerStepFunctionRequests(consignmentId, numberOfRequests = 0)
    validatePublishSnsMessageRequests()
    validatePersistenceRequests(6)
    validateErrorBucketPutRequests(consignmentId, numberOfErrors = 2)
    validateGetTaggingRequests(metadataObjectKey, 2, recordObjectKey, 1)
    validatePutTaggingRequests(metadataObjectKey, 1, recordObjectKey, 1, expectedPutTagsRequestXml)
  }

  private def mockBaseResponses(consignmentId: UUID, metadataObjectKey: String, metadata: String, assetSource: String, recordObjectKey: String): StubMapping = {
    authOkJson()
    mockS3GetObjectTagging(metadataObjectKey)
    mockS3GetObjectTagging(recordObjectKey)
    mockS3GetObjectStream(metadataObjectKey, metadata)
    mockS3PutObjectTagging(metadataObjectKey)
    mockS3PutObjectTagging(recordObjectKey)
    mockS3ListBucketResponse(userId, consignmentId, List(matchId), assetSource)
    mockSfnResponseOk()
    mockGraphQlAddFilesAndMetadataResponse
    mockGraphQlUpdateConsignmentStatusResponse
    mockGraphQlUpdateParentFolderResponse
    mockGraphQlAddConsignmentStatusResponse
    mockS3PutObject()
    mockGetUserDetails(userId)
    mockSnsResponseOk()
    mockGraphQlUpdateDraftMetadataFileNameResponse
  }

  private def validateGetObjectKeysRequests(consignmentId: UUID, numberOfRequests: Int = 1, assetSource: String): Unit = {
    wiremockS3.verify(
      exactly(numberOfRequests),
      getRequestedFor(anyUrl())
        .withUrl(s"/?list-type=2&max-keys=1000&prefix=$userId%2F$assetSource%2F$consignmentId%2F$category")
    )
  }

  private def validateMetadataReadRequests(numberOfRequests: Int = 1, metadataObjectKey: String): Unit = {
    wiremockS3.verify(
      exactly(numberOfRequests),
      getRequestedFor(anyUrl())
        .withUrl(s"/$metadataObjectKey?partNumber=1")
    )
  }

  private def validateTriggerStepFunctionRequests(consignmentId: UUID, numberOfRequests: Int = 1): Unit = {
    wiremockSfnServer.verify(
      exactly(numberOfRequests),
      postRequestedFor(anyUrl())
        .withRequestBody(containing(s"transfer_service_$consignmentId"))
    )
  }

  private def validatePublishSnsMessageRequests(numberOfRequests: Int = 1): Unit = {
    wiremockSnsServer.verify(
      exactly(numberOfRequests),
      postRequestedFor(anyUrl())
    )
  }

  private def validatePersistenceRequests(numberOfCalls: Int): Unit = {
    wiremockGraphqlServer.verify(
      exactly(numberOfCalls),
      postRequestedFor(anyUrl())
        .withUrl("/graphql")
    )
  }

  private def validateErrorBucketPutRequests(consignmentId: UUID, numberOfErrors: Int): Unit = {
    wiremockS3.verify(
      exactly(numberOfErrors),
      putRequestedFor(urlMatching(s"/transferErrorBucket/$consignmentId/load/.*"))
    )
  }

  private def validateGetTaggingRequests(metadataObjectKey: String, numberOfMetadataRequests: Int, recordObjectKey: String, numberOfRecordRequests: Int): Unit = {
    wiremockS3.verify(
      exactly(numberOfMetadataRequests),
      getRequestedFor(urlMatching(s"/$metadataObjectKey\\?tagging"))
    )

    wiremockS3.verify(
      exactly(numberOfRecordRequests),
      getRequestedFor(urlMatching(s"/$recordObjectKey\\?tagging"))
    )
  }

  private def validatePutTaggingRequests(
      metadataObjectKey: String,
      numberOfMetadataRequests: Int,
      recordObjectKey: String,
      numberOfRecordRequests: Int,
      expectedBodyXml: String
  ): Unit = {
    wiremockS3.verify(
      exactly(numberOfMetadataRequests),
      putRequestedFor(urlMatching(s"/$metadataObjectKey\\?tagging"))
        .withRequestBody(equalToXml(expectedBodyXml))
    )

    wiremockS3.verify(
      exactly(numberOfRecordRequests),
      putRequestedFor(urlMatching(s"/$recordObjectKey\\?tagging"))
        .withRequestBody(equalToXml(expectedBodyXml))
    )
  }

  private def validateNoObjectTagging(metadataObjectKey: String, recordObjectKey: String): Unit = {
    wiremockS3.verify(
      exactly(0),
      getRequestedFor(anyUrl())
        .withUrl(s"/$metadataObjectKey?tagging")
    )

    wiremockS3.verify(
      exactly(0),
      putRequestedFor(anyUrl())
        .withUrl(s"/$metadataObjectKey?tagging")
    )

    wiremockS3.verify(
      exactly(0),
      getRequestedFor(anyUrl())
        .withUrl(s"/$recordObjectKey?tagging")
    )

    wiremockS3.verify(
      exactly(0),
      putRequestedFor(anyUrl())
        .withUrl(s"/$recordObjectKey?tagging")
    )
  }

  private def defaultPutTagsBodyXml(assetProcessingTagValue: String = "Completed"): String =
    s"""<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
          <TagSet>
            <Tag>
              <Key>GuardDutyMalwareScanStatus</Key>
              <Value>NO_THREATS_FOUND</Value>
            </Tag>
            <Tag>
              <Key>ASSET_PROCESSING</Key>
              <Value>$assetProcessingTagValue</Value>
            </Tag>
          </TagSet>
        </Tagging>""".stripMargin.replaceAll("\\n", "")
}
