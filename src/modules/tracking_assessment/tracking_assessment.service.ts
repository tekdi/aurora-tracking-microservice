import {
  BadRequestException,
  HttpStatus,
  Inject,
  Injectable,
} from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { AssessmentTracking } from 'src/modules/tracking_assessment/entities/tracking-assessment-entity';
import { AssessmentTrackingScoreDetail } from 'src/modules/tracking_assessment/entities/tracking-assessment-score-details-entity';
import { Repository } from 'typeorm';
import {
  CreateAssessmentTrackingDto,
  EvaluationType,
} from './dto/tracking-assessment-create-dto';
import { Response } from 'express';
import APIResponse from 'src/common/utils/response';
import { SearchAssessmentTrackingDto } from './dto/tracking-assessment-search-dto';
import { IsUUID, isUUID } from 'class-validator';
import { CACHE_MANAGER } from '@nestjs/cache-manager';
import { Cache } from 'cache-manager';
import { ConfigService } from '@nestjs/config';
import { DataSource } from 'typeorm';
import { LoggerService } from 'src/common/logger/logger.service';
import { KafkaService } from 'src/kafka/kafka.service';
import { AiAssessment } from '../ai_assessment/entities/ai-assessment-entity';
import { AnswerSheetSubmissions } from 'src/modules/answer_sheet_submissions/entities/answer-sheet-submissions-entity';
import { AnswerSheetSubmissionsService } from 'src/modules/answer_sheet_submissions/answer_sheet_submissions.service';
import { In, IsNull, Not } from 'typeorm';
import { parseMultiAttemptIds } from './multi-attempt-assessments';


@Injectable()
export class TrackingAssessmentService {
  private ttl;
  private readonly multiAttemptContentIds: string[];
  constructor(
    @InjectRepository(AssessmentTracking)
    private assessmentTrackingRepository: Repository<AssessmentTracking>,
    @InjectRepository(AssessmentTrackingScoreDetail)
    private assessmentTrackingScoreDetailRepository: Repository<AssessmentTrackingScoreDetail>,
    @InjectRepository(AiAssessment)
    private aiAssessmentRepository: Repository<AiAssessment>,
    @InjectRepository(AnswerSheetSubmissions)
    private answersheetSubmissionRepository: Repository<AnswerSheetSubmissions>,
    private configService: ConfigService,
    @Inject(CACHE_MANAGER) private cacheService: Cache,
    private dataSource: DataSource,
    private loggerService: LoggerService,
    private readonly kafkaService: KafkaService,
    private readonly answerSheetSubmissionsService: AnswerSheetSubmissionsService,
  ) {
    this.ttl = this.configService.get('TTL');
    // Standalone assessments allow one attempt, except these content IDs.
    // Default: the SCP Eligibility Tests; MULTI_ATTEMPT_ASSESSMENT_IDS replaces the list.
    this.multiAttemptContentIds = parseMultiAttemptIds(
      this.configService.get<string>('MULTI_ATTEMPT_ASSESSMENT_IDS'),
    );
  }

  public async getAssessmentTrackingDetails(
    request: any,
    assessmentTrackingId: string,
    response: Response,
  ) {
    const apiId = 'api.get.assessmentTrackingId';
    
    // Extract tenantId from request headers
    const tenantId = request.headers.tenantId || request.headers.tenantid || null;
    if (!tenantId) {
      this.loggerService.error(
        'tenantId is required in the header',
        'BAD_REQUEST',
        apiId,
        assessmentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'tenantId is required in the header',
        'BAD_REQUEST',
        HttpStatus.BAD_REQUEST,
      );
    }
    
    if (!isUUID(assessmentTrackingId)) {
      this.loggerService.error(
        'Please Enter Valid UUID',
        'BAD_REQUEST',
        apiId,
        assessmentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'Please Enter Valid UUID',
        'BAD_REQUEST',
        HttpStatus.BAD_REQUEST,
      );
    }
    try {
      const ttl = this.ttl;
      const cacheKey = `${assessmentTrackingId}_${tenantId}`;
      const cachedData: any = await this.cacheService.get(cacheKey);
      if (cachedData) {
        this.loggerService.log(
          'Assessment data fetch successfully.',
          apiId,
          assessmentTrackingId,
        );
        return APIResponse.success(
          response,
          apiId,
          cachedData,
          HttpStatus.OK,
          'Assessment data fetch successfully.',
        );
      }
      const result = await this.findAssessment(assessmentTrackingId, tenantId);
      if (!result) {
        this.loggerService.error(
          'No data found.',
          'NOT_FOUND',
          apiId,
          assessmentTrackingId,
        );
        return APIResponse.error(
          response,
          apiId,
          'No data found.',
          'NOT_FOUND',
          HttpStatus.NOT_FOUND,
        );
      }
      await this.cacheService.set(cacheKey, result, ttl);
      this.loggerService.log(
        'Assessment data fetch successfully.',
        apiId,
        assessmentTrackingId,
      );
      return APIResponse.success(
        response,
        apiId,
        result,
        HttpStatus.OK,
        'Assessment data fetch successfully.',
      );
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        'Something went wrong in assessment creation',
        errorMessage,
        apiId,
        assessmentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'Something went wrong in assessment creation',
        errorMessage,
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  public async findAssessment(assessmentTrackingId, tenantId = null) {
    const whereCondition: any = {
      assessmentTrackingId: assessmentTrackingId,
    };
    
    if (tenantId) {
      whereCondition.tenantId = tenantId;
    }
    
    const result = await this.assessmentTrackingRepository.findOne({
      where: whereCondition,
    });
    if (result) {
      return result;
    }
    return false;
  }
  public async createAssessmentTracking(
    request: any,
    createAssessmentTrackingDto: CreateAssessmentTrackingDto,
    response: Response,
  ) {
    const apiId = 'api.create.assessment';
    try {
      // Extract tenantId from request (validated by TenantGuard)
      const tenantId = request.tenantId;
      this.loggerService.log(
        `Create assessment request received: course=${createAssessmentTrackingDto?.courseId}, content=${createAssessmentTrackingDto?.contentId}, unit=${createAssessmentTrackingDto?.unitId}, attempt=${createAssessmentTrackingDto?.attemptId}, submitedBy=${createAssessmentTrackingDto?.submitedBy}`,
        apiId,
        createAssessmentTrackingDto?.userId,
      );

      const allowedKeys = [
        'assessmentTrackingId',
        'userId',
        'courseId',
        'contentId',
        'attemptId',
        'createdOn',
        'lastAttemptedOn',
        'assessmentSummary',
        'totalMaxScore',
        'totalScore',
        'timeSpent',
        'unitId',
        'submitedBy',
      ];
      const errors = await this.validateCreateDTO(
        allowedKeys,
        createAssessmentTrackingDto,
      );

      if (errors.length > 0) {
        this.loggerService.error(
          `Invalid Key ${errors.join(', ')}`,
          JSON.stringify('Invalid Key.'),
          apiId,
          createAssessmentTrackingDto.userId,
        );
        return APIResponse.error(
          response,
          apiId,
          `Invalid Key ${errors.join(', ')}`,
          JSON.stringify('Invalid Key.'),
          HttpStatus.BAD_REQUEST,
        );
      }

      if (!isUUID(createAssessmentTrackingDto.userId)) {
        this.loggerService.error(
          'Please entire valid UUID.',
          'BAD_REQUEST',
          apiId,
          createAssessmentTrackingDto.userId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Please entire valid UUID.',
          JSON.stringify('Please entire valid UUID.'),
          HttpStatus.BAD_REQUEST,
        );
      }

      // Add tenantId to the DTO (validated by TenantGuard)
      createAssessmentTrackingDto['tenantId'] = tenantId;

      // for offline support - check submitedBy

      if (
        !createAssessmentTrackingDto.submitedBy ||
        createAssessmentTrackingDto.submitedBy === ''
      ) {
        createAssessmentTrackingDto.submitedBy = 'Online';
      } else {
        const allowedValues = ['AI', 'Online', 'Manual', 'AI Evaluator'];
        if (createAssessmentTrackingDto.submitedBy == 'AI Evaluator') {
          createAssessmentTrackingDto.submitedBy = 'AI';
        }
        if (!allowedValues.includes(createAssessmentTrackingDto.submitedBy)) {
          createAssessmentTrackingDto.submitedBy = 'Online';
        }
      }
      createAssessmentTrackingDto.evaluatedBy =
        createAssessmentTrackingDto.submitedBy as EvaluationType;

      let result;
      //replace existing record submitted by AI by manual new record
      if (createAssessmentTrackingDto.submitedBy == 'Manual') {
        const existingRecord = await this.assessmentTrackingRepository.findOne({
          where: {
            tenantId,
            userId: createAssessmentTrackingDto.userId,
            contentId: createAssessmentTrackingDto.contentId,
            courseId: createAssessmentTrackingDto.courseId,
            unitId: createAssessmentTrackingDto.unitId,
          },
        });
        let newRecord;
        if (existingRecord) {
          //update same record with all details in createAssessmentTrackingDto
          newRecord = {
            ...existingRecord,
            ...createAssessmentTrackingDto,
          };
          newRecord.assessmentTrackingId = existingRecord.assessmentTrackingId;
          result = await this.assessmentTrackingRepository.save(newRecord);
          this.loggerService.log(
            'Assessment updated successfully.',
            apiId,
            createAssessmentTrackingDto.userId,
          );
          // Replace the earlier (AI) score details with the ones in this submission.
          await this.assessmentTrackingScoreDetailRepository.delete({
            assessmentTrackingId: existingRecord.assessmentTrackingId,
          });
        } else {
          // No earlier record (e.g. no AI result yet): save the manual submission as a new record.
          result = await this.assessmentTrackingRepository.save(
            createAssessmentTrackingDto,
          );
        }
      } else {
        const { userId, courseId, contentId, unitId } =
          createAssessmentTrackingDto;
        // Duplicates are checked only for standalone assessments (content = unit = course);
        // if any of the three differs, duplicates are allowed.
        const isStandalone = contentId === unitId && unitId === courseId;
        const multiAttemptAllowed =
          this.multiAttemptContentIds.includes(contentId);
        if (isStandalone && multiAttemptAllowed) {
          this.loggerService.log(
            `Multi-attempt allowed (MULTI_ATTEMPT_ASSESSMENT_IDS), skipping duplicate check: course=${courseId}, content=${contentId}, unit=${unitId}`,
            apiId,
            userId,
          );
        } else if (isStandalone) {
          const exists = await this.assessmentTrackingRepository.findOne({
            where: { userId, courseId, contentId, unitId },
            select: ['assessmentTrackingId'],
          });
          if (exists) {
            this.loggerService.warn(
              `Duplicate assessment rejected: user=${userId}, course=${courseId}, content=${contentId}, unit=${unitId}, existingTrackingId=${exists.assessmentTrackingId}`,
              apiId,
            );
            return APIResponse.error(
              response,
              apiId,
              'Assessment already exist',
              'Assessment already exist',
              HttpStatus.BAD_REQUEST,
            );
          }
        }
        result = await this.assessmentTrackingRepository.save(
          createAssessmentTrackingDto,
        );
      }

      //save score details
      try {
        let testId = result.assessmentTrackingId;
        let score_detail = createAssessmentTrackingDto.assessmentSummary;
        let scoreObj = [];
        for (let i = 0; i < score_detail.length; i++) {
          let section: any = score_detail[i];
          let itemData = section?.data;
          if (itemData) {
            for (let j = 0; j < itemData.length; j++) {
              let dataItem = itemData[j];
              scoreObj.push({
                userId: createAssessmentTrackingDto.userId,
                assessmentTrackingId: testId,
                questionId: dataItem?.item?.id,
                pass: dataItem?.pass,
                sectionId: dataItem?.item?.sectionId,
                resValue: dataItem?.resvalues
                  ? JSON.stringify(dataItem.resvalues)
                  : '',
                duration: dataItem?.duration,
                score: dataItem?.score,
                maxScore: dataItem?.item?.maxscore,
                queTitle: dataItem?.item?.title,
                feedback: dataItem?.resvalues?.[0]?.AI_suggestion,
              });
            }
          }
        }
        //insert multiple items
        const result_score =
          await this.assessmentTrackingScoreDetailRepository.save(scoreObj);
        this.loggerService.log(
          `Score details saved: trackingId=${testId}, count=${scoreObj.length}`,
          apiId,
          createAssessmentTrackingDto.userId,
        );
      } catch (e) {
        //Error in CreateScoreDetail!
        this.loggerService.error(
          `Internal Server Error in CreateScoreDetail: trackingId=${result?.assessmentTrackingId}`,
          e.message || 'INTERNAL_SERVER_ERROR',
          apiId,
          createAssessmentTrackingDto.userId,
        );
      }
      this.loggerService.log(
        `Assessment submitted successfully: trackingId=${result.assessmentTrackingId}`,
        apiId,
        createAssessmentTrackingDto.userId,
      );

      this.publishTrackingEvent('created', result.assessmentTrackingId, apiId);

      return APIResponse.success(
        response,
        apiId,
        { assessmentTrackingId: result.assessmentTrackingId },
        HttpStatus.CREATED,
        'Assessment submitted successfully.',
      );
    } catch (e) {
      this.loggerService.error(
        'Failed to create assessment.',
        e.message || 'INTERNAL_SERVER_ERROR',
        apiId,
        createAssessmentTrackingDto?.userId,
      );
      const errorMessage = e.message || 'Internal Server Error';
      return APIResponse.error(
        response,
        apiId,
        'Failed to fetch assessment data.',
        errorMessage,
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  public async updateAssessmentTracking(
    request: any,
    assessmentTrackingId: string,
    updateObject: any,
    response: any,
  ) {
    const apiId = 'api.update.assessment';
    try {
      // Validate UUID
      if (!isUUID(assessmentTrackingId)) {
        this.loggerService.error(
          'Please enter a valid UUID.',
          'BAD_REQUEST',
          apiId,
          assessmentTrackingId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Please enter a valid UUID.',
          'Please enter a valid UUID.',
          HttpStatus.BAD_REQUEST,
        );
      }

      // Find the existing assessment record
      const existingRecord = await this.assessmentTrackingRepository.findOne({
        where: { assessmentTrackingId },
      });
      if (!existingRecord) {
        this.loggerService.error(
          'Assessment record not found.',
          'NOT_FOUND',
          apiId,
          assessmentTrackingId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Assessment record not found.',
          'NOT_FOUND',
          HttpStatus.NOT_FOUND,
        );
      }

      // Update the main assessment record
      const updatedRecord = {
        ...existingRecord,
        ...updateObject,
      };
      this.loggerService.log(
        'Updating assessment record with new values.',
        apiId,
        updatedRecord,
      );
      await this.assessmentTrackingRepository.save(updatedRecord);

      // If assessmentSummary (question details) is present, update related details
      if (
        updateObject.assessmentSummary &&
        Array.isArray(updateObject.assessmentSummary)
      ) {
        for (const section of updateObject.assessmentSummary) {
          const itemData = section?.data;
          if (itemData) {
            for (const dataItem of itemData) {
              // Update the score detail record for this question
              await this.assessmentTrackingScoreDetailRepository.update(
                {
                  assessmentTrackingId,
                  questionId: dataItem?.item?.id,
                },
                {
                  pass: dataItem?.pass,
                  sectionId: dataItem?.item?.sectionId,
                  resValue: dataItem?.resvalues
                    ? JSON.stringify(dataItem.resvalues)
                    : '',
                  duration: dataItem?.duration,
                  score: dataItem?.score,
                  maxScore: dataItem?.item?.maxscore,
                  queTitle: dataItem?.item?.title,
                  feedback: dataItem?.resvalues?.[0]?.AI_suggestion,
                },
              );
            }
          }
        }
      }

      this.loggerService.log(
        'Assessment and details updated successfully.',
        apiId,
        assessmentTrackingId,
      );
      return APIResponse.success(
        response,
        apiId,
        { assessmentTrackingId },
        HttpStatus.OK,
        'Assessment and details updated successfully.',
      );
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        'INTERNAL_SERVER_ERROR',
        apiId,
        assessmentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'Failed to update assessment data.',
        errorMessage,
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  public async searchAssessmentTrackingold(
    request: any,
    searchFilter: any,
    response: Response,
  ) {
    try {
      // Extract tenantId from request headers
      const tenantId = request.headers.tenantId || request.headers.tenantid || null;
      if (!tenantId) {
        this.loggerService.error(
          'tenantId is required in the header',
          'BAD_REQUEST',
          'searchAssessmentTracking',
        );
        return response.status(400).send({
          success: false,
          message: 'tenantId is required in the header',
          data: {},
        });
      }

      let output_result = [];
      const result = await this.dataSource.query(
        `SELECT "assessmentTrackingId","userId","courseId","contentId","attemptId","createdOn","lastAttemptedOn","totalMaxScore","totalScore","updatedOn","timeSpent","unitId","tenantId" FROM assessment_tracking WHERE "userId"=$1 and "contentId"=$2 and "courseId"=$3 and "unitId"=$4 and "tenantId"=$5`,
        [
          searchFilter?.userId,
          searchFilter?.contentId,
          searchFilter?.courseId,
          searchFilter?.unitId,
          tenantId,
        ],
      );
      for (let i = 0; i < result.length; i++) {
        const result_score = await this.dataSource.query(
          `SELECT "questionId","pass","sectionId","resValue","duration","score","maxScore","queTitle" FROM assessment_tracking_score_detail WHERE "assessmentTrackingId"=$1 `,
          [result[i].assessmentTrackingId],
        );
        let temp_result = result[i];
        temp_result.score_details = result_score;
        output_result.push(temp_result);
      }
      this.loggerService.log('success', 'searchAssessmentTracking');
      return response.status(200).send({
        success: true,
        message: 'success',
        data: output_result,
      });
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        errorMessage,
        'searchAssessmentTracking',
      );
      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }
  public async searchAssessmentTracking(
    request: any,
    searchFilter: any,
    response: Response,
  ) {
    try {
      let output_result = [];

      // Dynamically build WHERE clause and params
      const conditions = [];
      const params = [];

      if (searchFilter?.userId) {
        conditions.push(`"userId" = $${params.length + 1}`);
        params.push(searchFilter.userId);
      }

      if (searchFilter?.contentId) {
        conditions.push(`"contentId" = $${params.length + 1}`);
        params.push(searchFilter.contentId);
      }

      if (searchFilter?.courseId) {
        conditions.push(`"courseId" = $${params.length + 1}`);
        params.push(searchFilter.courseId);
      }

      if (searchFilter?.unitId) {
        conditions.push(`"unitId" = $${params.length + 1}`);
        params.push(searchFilter.unitId);
      }
      // Always add condition to exclude submittedBy AI
      conditions.push(`"evaluatedBy" IS DISTINCT FROM 'AI'`);
      const whereClause =
        conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';

      const result = await this.dataSource.query(
        `SELECT "assessmentTrackingId", "userId", "courseId", "contentId", "attemptId", "createdOn", "lastAttemptedOn", "totalMaxScore", "totalScore", "updatedOn", "timeSpent", "unitId"
         FROM assessment_tracking ${whereClause}`,
        params,
      );

      for (const tracking of result) {
        const result_score = await this.dataSource.query(
          `SELECT "questionId", "pass", "sectionId", "resValue", "duration", "score", "maxScore", "queTitle"
           FROM assessment_tracking_score_detail WHERE "assessmentTrackingId" = $1`,
          [tracking.assessmentTrackingId],
        );
        //conver score from string to number
        for (const score of result_score) {
          score.score = parseFloat(score.score);
        }
        tracking.score_details = result_score;
        output_result.push(tracking);
      }

      this.loggerService.log('success', 'searchAssessmentTracking');
      return response.status(200).send({
        success: true,
        message: 'success',
        data: output_result,
      });
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        errorMessage,
        'searchAssessmentTracking',
      );
      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }

  public async searchStatusAssessmentTracking(
    request: any,
    searchFilter: any,
    response: Response,
  ) {
    try {
      // Extract tenantId from request headers
      const tenantId = request.headers.tenantId || request.headers.tenantid || null;
      if (!tenantId) {
        this.loggerService.error(
          'tenantId is required in the header',
          'BAD_REQUEST',
          'searchStatusAssessmentTracking',
        );
        return response.status(400).send({
          success: false,
          message: 'tenantId is required in the header',
          data: {},
        });
      }

      //for courseId, unitId, contentId
      if(searchFilter?.courseId && searchFilter?.unitId && searchFilter?.contentId) 
      {
      let output_result = [];
      // Bound as array parameters ($3-$5) instead of being pasted into the SQL text.
      const contentIdArray: string[] = searchFilter?.contentId ?? [];
      const courseIdArray: string[] = searchFilter?.courseId ?? [];
      const unitIdArray: string[] = searchFilter?.unitId ?? [];
      let userIdArray = searchFilter?.userId;
      for (let i = 0; i < userIdArray.length; i++) {
        let userId = userIdArray[i];
        const result = await this.dataSource.query(
          `WITH latest_assessment AS (
              SELECT 
                  "assessmentTrackingId",
                  "userId",
                  "courseId",
                  "contentId",
                  "attemptId",
                  "createdOn",
                  "lastAttemptedOn",
                  "totalMaxScore",
                  "totalScore",
                  "updatedOn",
                  "timeSpent",
                  "unitId",
                  "tenantId",
                  ROW_NUMBER() OVER (PARTITION BY "userId", "courseId", "unitId", "contentId" ORDER BY CAST("totalScore" AS INTEGER) DESC) as row_num
              FROM 
                  assessment_tracking
              WHERE 
              "evaluatedBy" IS DISTINCT FROM 'AI' AND
              "userId" = $1 
                  AND "courseId" = ANY($3::text[]) 
                  AND "unitId" = ANY($4::text[]) 
                  AND "contentId" = ANY($5::text[]) 
                  AND "tenantId" = $2
          )
          SELECT 
              "assessmentTrackingId",
              "userId",
              "courseId",
              "contentId",
              "attemptId",
              "createdOn",
              "lastAttemptedOn",
              "totalMaxScore",
              "totalScore",
              "updatedOn",
              "timeSpent",
              "unitId",
              "tenantId"
          FROM 
              latest_assessment
          WHERE 
              row_num = 1;`,
          [userId, tenantId, courseIdArray, unitIdArray, contentIdArray],
        );
        for (let j = 0; j < result.length; j++) {
          let temp_result = result[j];
          let maxMark = temp_result?.totalMaxScore;
          let scoreMark = temp_result?.totalScore;
          let percentage = (scoreMark / maxMark) * 100;
          const roundedPercentage = parseFloat(percentage.toFixed(2)); // Rounds to 2 decimal places
          temp_result.percentage = roundedPercentage;
          result[j] = temp_result;
        }
        let percentage = 0;
        let status = '';
        if (result.length == contentIdArray.length) {
          let total_percentage = 0;
          for (let j = 0; j < result.length; j++) {
            let temp_result = result[j];
            total_percentage = total_percentage + temp_result?.percentage;
          }
          let temp_percentage = total_percentage / result.length;
          percentage = parseFloat(temp_percentage.toFixed(2));
          status = 'Completed';
        } else if (result.length == 0) {
          percentage = 0;
          status = 'Not_Started';
        } else {
          percentage = 0;
          status = 'In_Progress';
        }
        let temp_obj = {
          userId: userId,
          percentageString: `${percentage}%`,
          percentage: `${percentage}`,
          status: status,
          assessments: result,
        };
        output_result.push(temp_obj);
      }

      this.loggerService.log('success', 'searchStatusAssessmentTracking');
      return response.status(200).send({
        success: true,
        message: 'success',
        data: output_result,
      });
      }
      else{
        let output_result = [];
        let userIdArray = searchFilter?.userId;
        for (let i = 0; i < userIdArray.length; i++) {
          let userId = userIdArray[i];
          const result = await this.dataSource.query(
            `SELECT 
                "assessmentTrackingId",
                "userId",
                "courseId",
                "contentId",
                "attemptId",
                "createdOn",
                "lastAttemptedOn",
                "totalMaxScore",
                "totalScore",
                "updatedOn",
                "timeSpent",
                "unitId",
                "tenantId"
            FROM 
                assessment_tracking
            WHERE 
                "evaluatedBy" IS DISTINCT FROM 'AI' AND
                "userId" = $1 
                AND "tenantId" = $2;`,
            [userId, tenantId],
          );
          for (let j = 0; j < result.length; j++) {
            let temp_result = result[j];
            let maxMark = temp_result?.totalMaxScore;
            let scoreMark = temp_result?.totalScore;
            let percentage = (scoreMark / maxMark) * 100;
            const roundedPercentage = parseFloat(percentage.toFixed(2)); // Rounds to 2 decimal places
            temp_result.percentage = roundedPercentage;
            result[j] = temp_result;
          }
          let temp_obj = {
            userId: userId,
            assessments: result,
          };
          output_result.push(temp_obj);
        }
        //get all assesments from userid
        return response.status(200).send({
          success: true,
          message: 'success',
          data: output_result,
        });
      }
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        errorMessage,
        'searchStatusAssessmentTracking',
      );

      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }

  public async searchAssessmentRecords(
    request: any,
    searchAssessmentTrackingDto: SearchAssessmentTrackingDto,
    response: Response,
  ) {
    const apiId = 'api.list.assessment';

    try {
      // Extract tenantId from request headers
      const tenantId = request.headers.tenantId || request.headers.tenantid || null;
      if (!tenantId) {
        this.loggerService.error(
          'tenantId is required in the header',
          'BAD_REQUEST',
          apiId,
        );
        return APIResponse.error(
          response,
          apiId,
          'tenantId is required in the header',
          'BAD_REQUEST',
          HttpStatus.BAD_REQUEST,
        );
      }

      const filterKeys = [
        'assessmentTrackingId',
        'userId',
        'courseId',
        'unitId',
        'contentId',
        'tenantId',
      ];
      const paginationKeys = ['pageSize', 'page'];
      const sortKeys = ['field', 'order'];
      const orderValue = ['asc', 'desc'];
      const orderField = [
        'assessmentTrackingId',
        'userId',
        'courseId',
        'contentId',
        'attemptId',
        'createdOn',
        'lastAttemptedOn',
        'totalMaxScore',
        'totalScore',
        'updatedOn',
        'unitId',
      ];

      const { pagination, sort, filters } = searchAssessmentTrackingDto;
      let limit = pagination?.pageSize;
      let page = pagination?.page;
      const orderBy = sort?.field;
      const order = sort?.order;
      let offset = 0;
      let orderOption = {};
      const whereClause = {};
      const emptyValueKeys = {};
      let emptyKeysString = '';

      if (filters && Object.keys(filters).length > 0) {
        const invalidKey = await this.invalidKeyCheck(filters, filterKeys);
        if (invalidKey.length > 0) {
          this.loggerService.error(
            `Invalid key: ${invalidKey}`,
            'BAD_REQUEST',
            apiId,
          );
          return APIResponse.error(
            response,
            apiId,
            `Invalid key: ${invalidKey}`,
            'Invalid Key.',
            HttpStatus.BAD_REQUEST,
          );
        }

        Object.entries(filters).forEach(([key, value]) => {
          if (value === '') {
            this.loggerService.error(
              `Blank value for key '${key}'. Please provide a valid value.`,
              'BAD_REQUEST',
              apiId,
            );
            return APIResponse.error(
              response,
              apiId,
              `Blank value for key '${key}'. Please provide a valid value.`,
              'Blank value.',
              HttpStatus.BAD_REQUEST,
            );
          }
          whereClause[key] = value;
        });
      }

      // Always add tenantId to whereClause for tenant isolation
      whereClause['tenantId'] = tenantId;

      if (pagination && Object.keys(pagination).length > 0) {
        const invalidKey = await this.invalidKeyCheck(
          pagination,
          paginationKeys,
        );
        if (invalidKey.length > 0) {
          this.loggerService.error(
            `Invalid key: ${invalidKey}`,
            'BAD_REQUEST',
            apiId,
          );
          return APIResponse.error(
            response,
            apiId,
            `Invalid key: ${invalidKey}`,
            'Invalid Key',
            HttpStatus.BAD_REQUEST,
          );
        }
        if (limit > 0 && page > 0) {
          offset = limit * (page - 1);
        } else {
          limit = 200;
        }
      }

      if (sort && Object.keys(sort).length > 0) {
        const invalidKey = await this.invalidKeyCheck(sort, sortKeys);
        if (invalidKey.length > 0) {
          this.loggerService.error(
            `Invalid key: ${invalidKey}`,
            'BAD_REQUEST',
            apiId,
          );
          return APIResponse.error(
            response,
            apiId,
            `Invalid key: ${invalidKey}`,
            'Invalid Key',
            HttpStatus.BAD_REQUEST,
          );
        } else {
          if (orderBy === '' || order === '') {
            this.loggerService.error(
              `Blank value for order or field. Please provide a valid value.`,
              'BAD_REQUEST',
              apiId,
            );
            return APIResponse.error(
              response,
              apiId,
              `Blank value for order or field. Please provide a valid value.`,
              'Blank value.',
              HttpStatus.BAD_REQUEST,
            );
          }

          if (orderBy && order) {
            if (!orderValue.includes(order)) {
              this.loggerService.error(
                `Invalid sort order ${order}. Please use either 'asc' or 'desc'.`,
                'BAD_REQUEST',
                apiId,
              );
              return APIResponse.error(
                response,
                apiId,
                `Invalid sort order ${order}. Please use either 'asc' or 'desc'.`,
                'Invalid Sort Order.',
                HttpStatus.BAD_REQUEST,
              );
            }

            if (!orderField.includes(orderBy)) {
              this.loggerService.error(
                `Invalid sort field "${orderBy}". Please use a valid sorting field.`,
                'BAD_REQUEST',
                apiId,
              );
              return APIResponse.error(
                response,
                apiId,
                `Invalid sort field "${orderBy}". Please use a valid sorting field.`,
                'Invalid Sort field.',
                HttpStatus.BAD_REQUEST,
              );
            }
            orderOption[orderBy] = order.toUpperCase();
          }
        }
      }

      if (whereClause['userId'] && !isUUID(whereClause['userId'])) {
        this.loggerService.error(
          'Invalid User ID format. It must be a valid UUID.',
          'BAD_REQUEST',
          apiId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Invalid User ID format. It must be a valid UUID.',
          'Please enter a valid UUID.',
          HttpStatus.BAD_REQUEST,
        );
      }

      if (
        whereClause['assessmentTrackingId'] &&
        !isUUID(whereClause['assessmentTrackingId'])
      ) {
        this.loggerService.error(
          'Invalid Assessment Tracking ID format. It must be a valid UUID.',
          'BAD_REQUEST',
          apiId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Invalid Assessment Tracking ID format. It must be a valid UUID.',
          'Please enter a valid UUID.',
          HttpStatus.BAD_REQUEST,
        );
      }

      const [result, total] =
        await this.assessmentTrackingRepository.findAndCount({
          // Hidden only when showFlag is explicitly false. Most rows have
          // showFlag NULL, and "showFlag" <> false alone would skip them too.
          where: [
            { ...whereClause, showFlag: Not(false) },
            { ...whereClause, showFlag: IsNull() },
          ],
          order: orderOption,
          skip: offset,
          take: limit,
        });
      if (result.length == 0) {
        this.loggerService.error('No data found.', 'NOT_FOUND', apiId);
        return APIResponse.error(
          response,
          apiId,
          'No data found.',
          'NOT_FOUND',
          HttpStatus.NOT_FOUND,
        );
      }
      this.loggerService.log('Assessment data fetched successfully.', apiId);
      return APIResponse.success(
        response,
        apiId,
        result,
        HttpStatus.OK,
        'Assessment data fetched successfully.',
      );
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(errorMessage, 'INTERNAL_SERVER_ERROR', apiId);
      return APIResponse.error(
        response,
        apiId,
        'Failed to fetch assessment data.',
        errorMessage,
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  public async validateCreateDTO(
    allowedKeys: string[],
    dto: Record<string, any>,
  ) {
    const inputKeys = Object.keys(dto);
    const invalidKeys = inputKeys.filter((key) => !allowedKeys.includes(key));
    return invalidKeys;
  }

  public async invalidKeyCheck(givenKeys: any, acceptedKeys: string[]) {
    const invalidKeys = [];
    Object.entries(givenKeys).forEach(([key, value]) => {
      if (!acceptedKeys.includes(key)) {
        invalidKeys.push(key);
      }
    });
    return invalidKeys;
  }

  public async deleteAssessmentTracking(
    request: any,
    assessmentTrackingId: string,
    response: Response,
  ) {
    const apiId = 'api.delete.assessment';

    try {
      if (!isUUID(assessmentTrackingId)) {
        this.loggerService.error(
          'Please entire valid UUID.',
          'BAD_REQUEST',
          apiId,
          assessmentTrackingId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Please entire valid UUID.',
          'Please entire valid UUID.',
          HttpStatus.BAD_REQUEST,
        );
      }
      const getAssessmentData = await this.assessmentTrackingRepository.findOne(
        {
          where: {
            assessmentTrackingId: assessmentTrackingId,
          },
        },
      );

      if (!getAssessmentData) {
        this.loggerService.error(
          'Tracking Id not found.',
          'NOT_FOUND',
          apiId,
          assessmentTrackingId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Tracking Id not found.',
          'Tracking Id not found.',
          HttpStatus.NOT_FOUND,
        );
      }

      const deleteAssessment = await this.assessmentTrackingRepository.delete({
        assessmentTrackingId: assessmentTrackingId,
      });
      //delete all releated score details also
      const deleteAssessmentDetail =
        await this.assessmentTrackingScoreDetailRepository.delete({
          assessmentTrackingId: assessmentTrackingId,
        });
      if (deleteAssessment['affected'] > 0) {
        this.loggerService.log(
          'Assessment data deleted successfully.',
          apiId,
          assessmentTrackingId,
        );
        return APIResponse.success(
          response,
          apiId,
          { data: `${assessmentTrackingId} is Deleted` },
          HttpStatus.OK,
          'Assessment data deleted successfully.',
        );
      }
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        'INTERNAL_SERVER_ERROR',
        apiId,
        assessmentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'Failed to fetch assessment data.',
        'INTERNAL_SERVER_ERROR',
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  private async publishTrackingEvent(
    eventType: 'created' | 'updated' | 'deleted',
    assessmentTrackingId: string,
    apiId: string,
  ): Promise<void> {
    // Logging only: lines go to combined.log with the tracking id as `user`.
    // Behaviour is unchanged (same payload, still fire-and-forget at the caller).
    const eventName = `ASSESSMENT_${eventType.toUpperCase()}`;
    this.loggerService.log(`${eventName} publish started`, apiId, assessmentTrackingId);
    try {
      let trackingData: any = {};

      if (eventType === 'deleted') {
        trackingData = {
          assessmentTrackingId,
          deletedAt: new Date().toISOString(),
        };
      } else {
        try {
          const assessmentData =
            await this.assessmentTrackingRepository.findOne({
              where: { assessmentTrackingId },
            });

          if (!assessmentData) {
            this.loggerService.error(
              `${eventName}: assessment row not found while building payload (payload will have no row data)`,
              'KAFKA_PAYLOAD_NOT_FOUND',
              apiId,
              assessmentTrackingId,
            );
          }

          const assessmentScoreData =
            await this.assessmentTrackingScoreDetailRepository.find({
              where: { assessmentTrackingId },
            });

          trackingData = {
            ...assessmentData,
            scores: assessmentScoreData,
          };
        } catch (error) {
          this.loggerService.error(
            `${eventName}: reading payload data failed: ${error?.message || 'unknown error'}`,
            'KAFKA_PAYLOAD_READ_FAILED',
            apiId,
            assessmentTrackingId,
          );
          trackingData = { assessmentTrackingId };
        }
      }

      console.log(trackingData);

      const published = await this.kafkaService.publishTrackingEvent(
        eventType,
        trackingData,
        assessmentTrackingId,
      );

      if (published) {
        this.loggerService.log(
          `${eventName} published to Kafka`,
          apiId,
          assessmentTrackingId,
        );
      } else {
        this.loggerService.error(
          `${eventName} NOT published: Kafka is disabled`,
          'KAFKA_DISABLED',
          apiId,
          assessmentTrackingId,
        );
      }
    } catch (error) {
      this.loggerService.error(
        `${eventName} NOT published: ${error?.message || 'unknown error'}`,
        'KAFKA_PUBLISH_FAILED',
        apiId,
        assessmentTrackingId,
      );
    }
  }
  public async offlineAssessmentCheck(
    request: any,
    object: any,
    response: Response,
  ) {
    const apiId = 'api.offline.assessment.check';
    try {
      let result = await this.assessmentTrackingRepository.find({
        where: {
          userId: In(object.userIds),
          contentId: object.questionSetId,
        },
      });
      const answersheetSubmissionResponse =
        await this.answersheetSubmissionRepository.find({
          where: {
            userId: In(object.userIds),
            questionSetId: object.questionSetId,
          },
        });
      const questionsetPendingFromAI = answersheetSubmissionResponse.filter(
        (item) => item.status == 'RECEIVED',
      );

      // Get evaluation type for the question set
      let evaluationType = null;
        // Use the existing fetchEvalutionTypes method from answer sheet submissions service
      const questionSetDetails = await this.answerSheetSubmissionsService.fetchEvalutionTypes(object.questionSetId);
      evaluationType = questionSetDetails.evaluationType;

      // Filter assessment records based on evaluation type
      result = result.filter((item) => {
        // If evaluation type is 'offline', always keep the record
        if (evaluationType === 'offline') {
          return true;
        }
        return !questionsetPendingFromAI.some(
          (pendingItem) =>
            pendingItem.userId === item.userId &&
            pendingItem.questionSetId === item.contentId,
        );
      });
      if (result.length === 0 && questionsetPendingFromAI.length === 0) {
        this.loggerService.log(
          'No offline assessment records found.',
          apiId,
          object,
        );
        return APIResponse.success(
          response,
          apiId,
          [],
          HttpStatus.OK,
          'No offline assessment records found.',
        );
      }
      let finalResult = [];
      const bucketUrl = 'https://' + this.configService.get('AWS_BUCKET_NAME');
      if (result.length > 0) {
        const groupedByUser = new Map<string, typeof result>();

        for (const item of result) {
          if (!groupedByUser.has(item.userId)) {
            groupedByUser.set(item.userId, []);
          }
          groupedByUser.get(item.userId).push(item);
        }

        for (const [userId, records] of groupedByUser.entries()) {
          let uploadedFlag = false;
          let submitedFlag = false;
          let status;

          if (records.length === 1 && records[0].evaluatedBy === 'AI') {
            uploadedFlag = true;
            status = 'AI Processed';
          } else {
            submitedFlag = records.some(
              (item) => item.evaluatedBy === 'Manual',
            );
            if (submitedFlag) status = 'Approved';
          }

          let userAnswerSheetRecords = answersheetSubmissionResponse.filter(
            (item) => {
              return item.userId === userId;
            },
          );
          const finalFileUrls = userAnswerSheetRecords.flatMap((item) =>
            item.fileUrls.map((filePath: string) => `${bucketUrl}/${filePath}`),
          );

          finalResult.push({
            userId,
            uploadedFlag,
            submitedFlag,
            status,
            records,
            fileUrls: finalFileUrls,
          });
        }
      }
      if (questionsetPendingFromAI.length > 0) {
        questionsetPendingFromAI.forEach((item) => {
          let fileUrls = item.fileUrls.map((filePath: string) => {
            return `${bucketUrl}/${filePath}`;
          });
          item.fileUrls = fileUrls;
          finalResult.push({
            userId: item.userId,
            uploadedFlag: false,
            submitedFlag: false,
            status: 'AI Pending',
            records: [item],
            fileUrls: fileUrls,
          });
        });
      }

      this.loggerService.log(
        'Status of assessment fetched successfully.',
        apiId,
        finalResult.toString(),
      );
      return APIResponse.success(
        response,
        apiId,
        finalResult,
        HttpStatus.OK,
        'Status of assessment fetched successfully.',
      );
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(errorMessage, 'INTERNAL_SERVER_ERROR', apiId);
      return APIResponse.error(
        response,
        apiId,
        'Failed to check offline assessment status.',
        errorMessage,
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }
}
