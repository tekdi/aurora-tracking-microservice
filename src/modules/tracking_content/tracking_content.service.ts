import {
  BadRequestException,
  HttpStatus,
  Inject,
  Injectable,
} from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { ContentTracking } from 'src/modules/tracking_content/entities/tracking-content-entity';
import { ContentTrackingDetail } from 'src/modules/tracking_content/entities/tracking-content-details-entity';
import { Repository, MoreThan } from 'typeorm';
import { CreateContentTrackingDto } from './dto/tracking-content-create-dto';
import { Response } from 'express';
import APIResponse from 'src/common/utils/response';
import { SearchContentTrackingDto } from './dto/tracking-content-search-dto';
import { IsUUID, isUUID } from 'class-validator';
import { CACHE_MANAGER } from '@nestjs/cache-manager';
import { Cache } from 'cache-manager';
import { ConfigService } from '@nestjs/config';
import { DataSource } from 'typeorm';
import { LoggerService } from 'src/common/logger/logger.service';
import { KafkaService } from 'src/kafka/kafka.service';

@Injectable()
export class TrackingContentService {
  private ttl;
  constructor(
    @InjectRepository(ContentTracking)
    private contentTrackingRepository: Repository<ContentTracking>,
    @InjectRepository(ContentTrackingDetail)
    private contentTrackingDetailRepository: Repository<ContentTrackingDetail>,
    private configService: ConfigService,
    @Inject(CACHE_MANAGER) private cacheService: Cache,
    private dataSource: DataSource,
    private loggerService: LoggerService,
    private readonly kafkaService: KafkaService,
  ) {
    this.ttl = this.configService.get('TTL');
  }

  public async getContentTrackingDetails(
    request: any,
    contentTrackingId: string,
    response: Response,
  ) {
    const apiId = 'api.get.contentTrackingId';
    
    // Extract tenantId from request headers
    const tenantId = request.headers.tenantId || request.headers.tenantid || null;
    if (!tenantId) {
      this.loggerService.error(
        'tenantId is required in the header',
        'BAD_REQUEST',
        apiId,
        contentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'tenantId is required in the header',
        'BAD_REQUEST',
        HttpStatus.BAD_REQUEST,
      );
    }
    
    if (!isUUID(contentTrackingId)) {
      this.loggerService.error(
        'Please Enter Valid UUID',
        'BAD_REQUEST',
        apiId,
        contentTrackingId,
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
      const cacheKey = `${contentTrackingId}_${tenantId}`;
      const cachedData: any = await this.cacheService.get(cacheKey);
      if (cachedData) {
        this.loggerService.log(
          'Content data fetch successfully.',
          apiId,
          contentTrackingId,
        );
        return APIResponse.success(
          response,
          apiId,
          cachedData,
          HttpStatus.OK,
          'Content data fetch successfully.',
        );
      }
      const result = await this.findContent(contentTrackingId, tenantId);
      if (!result) {
        this.loggerService.error(
          'No data found.',
          'NOT_FOUND',
          apiId,
          contentTrackingId,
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
        'Content data fetch successfully.',
        apiId,
        contentTrackingId,
      );
      return APIResponse.success(
        response,
        apiId,
        result,
        HttpStatus.OK,
        'Content data fetch successfully.',
      );
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        errorMessage,
        apiId,
        contentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'Something went wrong in content creation',
        errorMessage,
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  public async findContent(contentTrackingId, tenantId = null) {
    const whereCondition: any = {
      contentTrackingId: contentTrackingId,
    };
    
    if (tenantId) {
      whereCondition.tenantId = tenantId;
    }
    
    const result = await this.contentTrackingRepository.findOne({
      where: whereCondition,
    });
    if (result) {
      return result;
    }
    return false;
  }
  public async createContentTracking(
    request: any,
    createContentTrackingDto: CreateContentTrackingDto,
    response: Response,
  ) {
    const apiId = 'api.create.content';
    try {
      // Extract tenantId from request (validated by TenantGuard)
      const tenantId = request.tenantId;
      
      const allowedKeys = [
        'contentTrackingId',
        'userId',
        'courseId',
        'contentId',
        'contentType',
        'contentMime',
        'createdOn',
        'lastAccessOn',
        'detailsObject',
        'unitId',
        'tenantId',
        'resumeData'
      ];
      const errors = await this.validateCreateDTO(
        allowedKeys,
        createContentTrackingDto,
      );

      if (errors.length > 0) {
        this.loggerService.error(
          `Invalid Key ${errors.join(', ')}`,
          'BAD_REQUEST',
          apiId,
        );
        return APIResponse.error(
          response,
          apiId,
          `Invalid Key ${errors.join(', ')}`,
          JSON.stringify('Invalid Key.'),
          HttpStatus.BAD_REQUEST,
        );
      }

      if (!isUUID(createContentTrackingDto.userId)) {
        this.loggerService.error(
          'Please entire valid UUID.',
          'BAD_REQUEST',
          apiId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Please entire valid UUID.',
          JSON.stringify('Please entire valid UUID.'),
          HttpStatus.BAD_REQUEST,
        );
      }

      //get detailsObject for extract details
      const detailsObject : any = createContentTrackingDto.detailsObject;
      delete createContentTrackingDto.detailsObject;

      // Add tenantId to the DTO (validated by TenantGuard)
      createContentTrackingDto['tenantId'] = tenantId;

      //find contentTracking
      const result_content = await this.dataSource.query(
        `SELECT "contentTrackingId","contentType","contentMime" FROM content_tracking WHERE "userId"=$1 and "contentId"=$2 and "courseId"=$3 and "unitId"=$4 and "tenantId"=$5`,
        [
          createContentTrackingDto?.userId,
          createContentTrackingDto?.contentId,
          createContentTrackingDto?.courseId,
          createContentTrackingDto?.unitId,
          createContentTrackingDto?.tenantId
        ],
      );
      let contentTrackingId = '';
      if (result_content.length > 0) {
        contentTrackingId = result_content[0]?.contentTrackingId;
        try{     
          let contentType = result_content[0]?.contentType;
          let contentMime = result_content[0]?.contentMime;
          let checkContentType = ['COLLECTION','h5p','html','mp3','mp4','pdf','quml','webm','youtube']
          let checkcContentMime = ['application/vnd.ekstep.content-collection','mp3','quml','mp4']
          //update contentType and contentMime if data mismatch
          if(checkContentType.includes(contentType) || checkcContentMime.includes(contentMime))
          {
            await this.dataSource.query(
              `UPDATE content_tracking set "contentType"=$2, "contentMime"=$3 WHERE "contentTrackingId"=$1`,
              [
                contentTrackingId,
                createContentTrackingDto?.contentType,
                createContentTrackingDto?.contentMime,
              ],
            );
          }
        }
        catch(e){}
      } else {
        const result = await this.contentTrackingRepository.save(
          createContentTrackingDto,
        );
        contentTrackingId = result.contentTrackingId;
      }
      if(detailsObject){
        const progressItem = detailsObject.find(item => item.eid == "PROGRESS");
        if (progressItem) {
          // Execute your condition here
          // console.log("PROGRESS event found", progressItem);
          //update resumeData if eid progress
          try{
            if(progressItem?.edata?.resumeData){
              createContentTrackingDto.resumeData=progressItem?.edata?.resumeData;
            }
            else{
              createContentTrackingDto.resumeData="0";
            }
          }
          catch(e){
          }
          let temp_resumeData=createContentTrackingDto.resumeData ? createContentTrackingDto.resumeData : 0;
          await this.dataSource.query(
            `UPDATE content_tracking set "resumeData"=$2 WHERE "contentTrackingId"=$1`,
            [
              contentTrackingId,
              temp_resumeData
            ],
          );
        }
      }

      //save content details
      let savedDetails = [];
      try {
        let testId = contentTrackingId;
        let details = detailsObject;
        let detailsObj = [];
        for (let i = 0; i < details.length; i++) {
          let detail: any = details[i];
          let eid = detail?.eid;
          let edata = detail?.edata;
          if (eid && edata && eid!='PROGRESS') {
            detailsObj.push({
              contentTrackingId: testId,
              userId: createContentTrackingDto.userId,
              eid: eid,
              edata: edata,
              duration: edata?.duration || null,
              mode: edata?.mode || '',
              pageid: edata?.pageid || '',
              type: edata?.type || '',
              subtype: edata?.subtype || '',
              summary: edata?.summary || [],
              progress: edata?.summary
                ? edata.summary[0]?.progress || null
                : null,
            });
          }
        }
        //console.log(detailsObj);
        //insert multiple items
        const result_score =
          await this.contentTrackingDetailRepository.save(detailsObj);
        //console.log('result_score', result_score);
        savedDetails = result_score; // Store the newly saved details
      } catch (e) {
        //Error in CreateDetail!
        console.log(e);
      }
      this.loggerService.log('Content submitted successfully.', apiId);

      // Publish content tracking event to Kafka with only new details
      this.publishContentTrackingEvent('created', contentTrackingId, apiId, savedDetails, tenantId);

      return APIResponse.success(
        response,
        apiId,
        { contentTrackingId: contentTrackingId },
        HttpStatus.CREATED,
        'Content submitted successfully.',
      );
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        'Failed to fetch content data.',
        'INTERNAL_SERVER_ERROR',
        apiId,
      );
      return APIResponse.error(
        response,
        apiId,
        'Failed to fetch content data.',
        errorMessage,
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  public async searchContentTracking(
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
          'searchContentTracking',
        );
        return response.status(400).send({
          success: false,
          message: 'tenantId is required in the header',
          data: {},
        });
      }

      let output_result = [];
      const result = await this.dataSource.query(
        `SELECT "contentTrackingId","userId","courseId","contentId","contentType","contentMime","createdOn","lastAccessOn","updatedOn","unitId","tenantId","resumeData" FROM content_tracking WHERE "userId"=$1 and "contentId"=$2 and "courseId"=$3 and "unitId"=$4 and "tenantId"=$5`,
        [
          searchFilter?.userId,
          searchFilter?.contentId,
          searchFilter?.courseId,
          searchFilter?.unitId,
          tenantId,
        ],
      );
      for (let i = 0; i < result.length; i++) {
        const result_details = await this.dataSource.query(
          `SELECT "eid","edata","duration","mode","pageid","type","subtype","summary","progress","createdOn","updatedOn" FROM content_tracking_details WHERE "contentTrackingId"=$1 `,
          [result[i].contentTrackingId],
        );
        let temp_result = result[i];
        temp_result.details = result_details;
        output_result.push(temp_result);
      }
      this.loggerService.log('success', 'searchContentTracking');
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
        'searchContentTracking',
      );
      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }

  public async searchStatusContentTracking(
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
          'searchStatusContentTracking',
        );
        return response.status(400).send({
          success: false,
          message: 'tenantId is required in the header',
          data: {},
        });
      }

      let output_result = [];
      // Bound as array parameters ($3-$5) instead of being pasted into the SQL text.
      const contentIdArray: string[] = searchFilter?.contentId ?? [];
      const courseIdArray: string[] = searchFilter?.courseId ?? [];
      const unitIdArray: string[] = searchFilter?.unitId ?? [];
      let userIdArray = searchFilter?.userId;
      for (let ii = 0; ii < userIdArray.length; ii++) {
        let userId = userIdArray[ii];
        const result = await this.dataSource.query(
          `WITH latest_content AS (
              SELECT 
                  "contentTrackingId",
                  "userId",
                  "courseId",
                  "contentId",
                  "contentType",
                  "contentMime",
                  "createdOn",
                  "lastAccessOn",
                  "updatedOn",
                  "unitId",
                  "tenantId",
                  "resumeData",
                  ROW_NUMBER() OVER (PARTITION BY "userId", "courseId", "unitId", "contentId" ORDER BY "createdOn" DESC) as row_num
              FROM 
                  content_tracking
              WHERE 
                  "userId" = $1 
                  AND "courseId" = ANY($3::text[]) 
                  AND "unitId" = ANY($4::text[]) 
                  AND "contentId" = ANY($5::text[])
                  AND "tenantId" = $2
          )
          SELECT 
              "contentTrackingId",
              "userId",
              "courseId",
              "contentId",
              "contentType",
              "contentMime",
              "createdOn",
              "lastAccessOn",
              "updatedOn",
              "unitId",
              "tenantId"
          FROM 
              latest_content
          WHERE 
              row_num = 1;`,
          [userId, tenantId, courseIdArray, unitIdArray, contentIdArray],
        );
        //find out details
        let output_result_details = [];
        for (let i = 0; i < result.length; i++) {
          const result_details = await this.dataSource.query(
            `SELECT "eid","edata","duration","mode","pageid","type","subtype","summary","progress","createdOn","updatedOn" FROM content_tracking_details WHERE "contentTrackingId"=$1 `,
            [result[i].contentTrackingId],
          );
          //find status
          let percentage = 0;
          let status = 'Not_Started';
          for (let j = 0; j < result_details.length; j++) {
            let temp_result_details = result_details[j];
            if (temp_result_details?.eid == 'START') {
              status = 'In_Progress';
              percentage = temp_result_details?.progress;
            }
            if (temp_result_details?.eid == 'END') {
              status = 'Completed';
              percentage = temp_result_details?.progress;
              break;
            }
          }
          let temp_result = result[i];
          temp_result.percentage = percentage;
          temp_result.status = status;
          temp_result.details = result_details;
          output_result_details.push(temp_result);
        }
        let temp_obj = {
          userId: userId,
          contents: output_result_details,
        };
        output_result.push(temp_obj);
      }

      this.loggerService.log('success', 'searchStatusContentTracking');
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
        'searchStatusContentTracking',
      );
      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }

  public async searchStatusCourseTracking(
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
          'searchStatusCourseTracking',
        );
        return response.status(400).send({
          success: false,
          message: 'tenantId is required in the header',
          data: {},
        });
      }

      //courseId
      let courseIdArray = searchFilter?.courseId;
      let userIdArray = searchFilter?.userId;
      let type = searchFilter?.type;
      let fromDate = searchFilter?.fromDate;
      let toDate = searchFilter?.toDate;

      if (type && type == 'topperformer') {
        if (!userIdArray || !Array.isArray(userIdArray) || userIdArray.length === 0) {
          return response.status(400).send({
            success: false,
            message: 'userId array is required',
            data: {},
          });
        }

        if (!fromDate || !toDate) {
          return response.status(400).send({
            success: false,
            message: 'fromDate and toDate are required',
            data: {},
          });
        }

        const certificateQuery = `
          SELECT "userId", "courseId", "certificateId", status, "issuedOn", "createdOn", "updatedOn", "completedOn", "completionPercentage", progress
          FROM user_course_certificate
          WHERE "userId" = ANY($1::uuid[]) AND "tenantId" = $2 AND "issuedOn" >= $3 AND "issuedOn" <= $4
          ORDER BY "issuedOn" DESC
        `;

        const certificateResults = await this.dataSource.query(certificateQuery, [
          userIdArray,
          tenantId,
          fromDate,
          toDate,
        ]);

        const data = userIdArray.map((userId) => ({
          userId,
          certificates: certificateResults.filter((row) => row.userId === userId),
        }));

        this.loggerService.log('success', 'searchStatusCourseTracking');
        return response.status(200).send({
          success: true,
          message: 'success',
          data,
        });
      }

      // Validate input
      if (!courseIdArray || !Array.isArray(courseIdArray) || courseIdArray.length === 0) {
        return response.status(400).send({
          success: false,
          message: 'courseId array is required',
          data: {},
        });
      }

      if (!userIdArray || !Array.isArray(userIdArray) || userIdArray.length === 0) {
        return response.status(400).send({
          success: false,
          message: 'userId array is required',
          data: {},
        });
      }

      if(type && type=='dashboard')
      {
        const certificateQuery = `
          SELECT "userId", "courseId", status, "issuedOn", "createdOn", "updatedOn"
          FROM user_course_certificate
          WHERE "courseId" = ANY($1) AND "userId" = ANY($2::uuid[]) AND "tenantId" = $3
        `;

        const attemptQuery = `
          SELECT "userId", "courseId", COUNT("assessmentTrackingId") as attempt_count
          FROM assessment_tracking
          WHERE "courseId" = ANY($1) AND "userId" = ANY($2::uuid[]) AND "tenantId" = $3
          GROUP BY "userId", "courseId"
        `;

        const [certificateResults, attemptResults] = await Promise.all([
          this.dataSource.query(certificateQuery, [courseIdArray, userIdArray, tenantId]),
          this.dataSource.query(attemptQuery, [courseIdArray, userIdArray, tenantId]),
        ]);

        const statusMap = new Map<
          string,
          { status: string; issuedOn: Date | null; createdOn: Date | null; updatedOn: Date | null }
        >();
        for (const row of certificateResults) {
          statusMap.set(`${row.courseId}_${row.userId}`, {
            status: row.status,
            issuedOn: row.issuedOn,
            createdOn: row.createdOn,
            updatedOn: row.updatedOn,
          });
        }

        const attemptMap = new Map<string, number>();
        for (const row of attemptResults) {
          attemptMap.set(`${row.courseId}_${row.userId}`, parseInt(row.attempt_count) || 0);
        }

        const data = courseIdArray.map((courseId) => {
          const userStatusMap: Record<
            string,
            {
              status: string;
              highestAttempt: number;
              issuedOn: Date | null;
              createdOn: Date | null;
              updatedOn: Date | null;
            }
          > = {};

          for (const userId of userIdArray) {
            const key = `${courseId}_${userId}`;
            const certificate = statusMap.get(key);
            const rawStatus = certificate?.status;
            const status =
              !rawStatus || rawStatus.toLowerCase() === 'enrolled'
                ? 'not_started'
                : rawStatus;

            userStatusMap[userId] = {
              status,
              highestAttempt: attemptMap.get(key) || 0,
              issuedOn: certificate?.issuedOn ?? null,
              createdOn: certificate?.createdOn ?? null,
              updatedOn: certificate?.updatedOn ?? null,
            };
          }

          return { [courseId]: userStatusMap };
        });

        this.loggerService.log('success', 'searchStatusCourseTracking');
        return response.status(200).send({
          success: true,
          message: 'success',
          data,
        });
      }
      else
      {
        // OPTIMIZED: Single query using JOINs, WHERE IN, and aggregation
        // This replaces nested loops with hundreds of individual queries
        const query = `
          WITH content_status AS (
            SELECT 
              ct."userId",
              ct."courseId",
              ct."contentId",
              ct."contentTrackingId",
              ct."createdOn",
              ct."resumeData",
              -- Determine status based on eid events
              -- END event = Completed, START event = In_Progress, neither = Not_Started
              CASE 
                WHEN MAX(CASE WHEN ctd.eid = 'END' THEN 1 ELSE 0 END) = 1 THEN 'Completed'
                WHEN MAX(CASE WHEN ctd.eid = 'START' THEN 1 ELSE 0 END) = 1 THEN 'In_Progress'
                ELSE 'Not_Started'
              END as status
            FROM content_tracking ct
            LEFT JOIN content_tracking_details ctd ON ct."contentTrackingId" = ctd."contentTrackingId"
            WHERE 
              ct."userId" = ANY($1::uuid[])
              AND ct."courseId" = ANY($2)
              AND ct."tenantId" = $3
            GROUP BY 
              ct."userId", 
              ct."courseId", 
              ct."contentId", 
              ct."contentTrackingId",
              ct."createdOn"
          ),
          course_summary AS (
            SELECT 
              "userId",
              "courseId",
              COUNT(*) FILTER (WHERE status = 'In_Progress') as in_progress,
              COUNT(*) FILTER (WHERE status = 'Completed') as completed,
              MIN("createdOn") as started_on,
              array_agg("contentId") FILTER (WHERE status = 'In_Progress') as in_progress_list,
              array_agg("contentId") FILTER (WHERE status = 'Completed') as completed_list
            FROM content_status
            GROUP BY "userId", "courseId"
          )
          SELECT 
            "userId",
            "courseId",
            COALESCE(in_progress, 0) as in_progress,
            COALESCE(completed, 0) as completed,
            started_on,
            COALESCE(in_progress_list, ARRAY[]::text[]) as in_progress_list,
            COALESCE(completed_list, ARRAY[]::text[]) as completed_list
          FROM course_summary
          ORDER BY "userId", "courseId";
        `;

        const results = await this.dataSource.query(query, [
          userIdArray,
          courseIdArray,
          tenantId,
        ]);

        // Transform results into the expected format
        const userMap = new Map<string, any>();

        for (const row of results) {
          const userId = row.userId;
          const courseId = row.courseId;

          if (!userMap.has(userId)) {
            userMap.set(userId, {
              userId: userId,
              course: [],
            });
          }

          userMap.get(userId).course.push({
            courseId: courseId,
            in_progress: parseInt(row.in_progress) || 0,
            completed: parseInt(row.completed) || 0,
            started_on: row.started_on,
            in_progress_list: row.in_progress_list || [],
            completed_list: row.completed_list || [],
          });
        }

        // Ensure all requested users are in the response, even with no data
        const userList = userIdArray.map((userId) => {
          if (userMap.has(userId)) {
            return userMap.get(userId);
          } else {
            // User has no tracking data, return empty course list
            return {
              userId: userId,
              course: courseIdArray.map((courseId) => ({
                courseId: courseId,
                in_progress: 0,
                completed: 0,
                started_on: null,
                in_progress_list: [],
                completed_list: [],
              })),
            };
          }
        });

        this.loggerService.log('success', 'searchStatusCourseTracking');
        return response.status(200).send({
          success: true,
          message: 'success',
          data: userList,
        });
      }
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        errorMessage,
        'searchStatusCourseTracking',
      );
      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }

  public async searchStatusUnitTracking(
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
          'searchStatusUnitTracking',
        );
        return response.status(400).send({
          success: false,
          message: 'tenantId is required in the header',
          data: {},
        });
      }

      //courseId
      let courseId = searchFilter?.courseId;
      let unitIdArray = searchFilter?.unitId;
      let userIdArray = searchFilter?.userId;
      let userList = [];
      for (let ii = 0; ii < userIdArray.length; ii++) {
        let userId = userIdArray[ii];
        let unitList = [];
        for (let jj = 0; jj < unitIdArray.length; jj++) {
          let unitId = unitIdArray[jj];
          const result = await this.dataSource.query(
            `SELECT "contentTrackingId","userId","courseId","lastAccessOn","createdOn","updatedOn","contentId","tenantId","resumeData" FROM content_tracking WHERE "userId"=$1 and "courseId"=$2 and "unitId"=$3 and "tenantId"=$4 order by "createdOn" asc;`,
            [userId, courseId, unitId, tenantId],
          );
          let in_progress = 0;
          let completed = 0;
          let in_progress_list = [];
          let completed_list = [];
          for (let i = 0; i < result.length; i++) {
            const result_details = await this.dataSource.query(
              `SELECT "eid","edata","duration","mode","pageid","type","subtype","summary","progress","createdOn","updatedOn" FROM content_tracking_details WHERE "contentTrackingId"=$1 `,
              [result[i].contentTrackingId],
            );
            //find status
            let percentage = 0;
            let status = 'Not_Started';
            for (let j = 0; j < result_details.length; j++) {
              let temp_result_details = result_details[j];
              if (temp_result_details?.eid == 'START') {
                status = 'In_Progress';
                percentage = temp_result_details?.progress;
              }
              if (temp_result_details?.eid == 'END') {
                status = 'Completed';
                percentage = temp_result_details?.progress;
                break;
              }
            }
            if (status == 'In_Progress') {
              in_progress++;
              in_progress_list.push(result[i].contentId);
            } else if (status == 'Completed') {
              completed++;
              completed_list.push(result[i].contentId);
            }
          }
          unitList.push({
            unitId: unitId,
            courseId: courseId,
            in_progress: in_progress,
            completed: completed,
            started_on: result[0]?.createdOn ? result[0].createdOn : null,
            in_progress_list: in_progress_list,
            completed_list: completed_list,
          });
        }
        userList.push({ userId: userId, unit: unitList });
      }
      this.loggerService.log('success', 'searchStatusUnitTracking');
      return response.status(200).send({
        success: true,
        message: 'success',
        data: userList,
      });
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.log(
        errorMessage,
        errorMessage,
        'searchStatusUnitTracking',
      );
      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }

  public async searchContentRecords(
    request: any,
    searchContentTrackingDto: SearchContentTrackingDto,
    response: Response,
  ) {
    const apiId = 'api.list.content';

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
        'contentTrackingId',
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
        'contentTrackingId',
        'userId',
        'courseId',
        'unitId',
        'contentId',
        'contentType',
        'contentMime',
        'createdOn',
        'lastAccessOn',
        'updatedOn',
      ];

      const { pagination, sort, filters } = searchContentTrackingDto;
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
        whereClause['contentTrackingId'] &&
        !isUUID(whereClause['contentTrackingId'])
      ) {
        this.loggerService.error(
          'Invalid Content Tracking ID format. It must be a valid UUID.',
          'BAD_REQUEST',
          apiId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Invalid Content Tracking ID format. It must be a valid UUID.',
          'Please enter a valid UUID.',
          HttpStatus.BAD_REQUEST,
        );
      }

      const [result, total] = await this.contentTrackingRepository.findAndCount(
        {
          where: whereClause,
          order: orderOption,
          skip: offset,
          take: limit,
        },
      );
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
      this.loggerService.log('Content data fetched successfully.', apiId);
      return APIResponse.success(
        response,
        apiId,
        result,
        HttpStatus.OK,
        'Content data fetched successfully.',
      );
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(errorMessage, 'INTERNAL_SERVER_ERROR', apiId);
      return APIResponse.error(
        response,
        apiId,
        'Failed to fetch content data.',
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

  public async deleteContentTracking(
    request: any,
    contentTrackingId: string,
    response: Response,
  ) {
    const apiId = 'api.delete.content';
    try {
      // Extract tenantId from request headers
      const tenantId = request.headers.tenantId || request.headers.tenantid || request.headers['x-tenant-id'] || null;

      if (!isUUID(contentTrackingId)) {
        return APIResponse.error(
          response,
          apiId,
          'Please entire valid UUID.',
          'Please entire valid UUID.',
          HttpStatus.BAD_REQUEST,
        );
      }
      const getContentData = await this.contentTrackingRepository.findOne({
        where: {
          contentTrackingId: contentTrackingId,
        },
      });

      if (!getContentData) {
        this.loggerService.error(
          'Tracking Id not found.',
          'NOT_FOUND',
          apiId,
          contentTrackingId,
        );
        return APIResponse.error(
          response,
          apiId,
          'Tracking Id not found.',
          'Tracking Id not found.',
          HttpStatus.NOT_FOUND,
        );
      }

      const deleteContent = await this.contentTrackingRepository.delete({
        contentTrackingId: contentTrackingId,
      });
      const deleteContentDetail =
        await this.contentTrackingDetailRepository.delete({
          contentTrackingId: contentTrackingId,
        });
      if (deleteContent['affected'] > 0) {
        this.loggerService.log(
          'Content data deleted successfully.',
          apiId,
          contentTrackingId,
        );

        // Publish content tracking delete event to Kafka
        this.publishContentTrackingEvent('deleted', contentTrackingId, apiId, undefined, tenantId);

        return APIResponse.success(
          response,
          apiId,
          { data: `${contentTrackingId} is Deleted` },
          HttpStatus.OK,
          'Content data fetch successfully.',
        );
      }
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.error(
        errorMessage,
        'INTERNAL_SERVER_ERROR',
        apiId,
        contentTrackingId,
      );
      return APIResponse.error(
        response,
        apiId,
        'Failed to fetch content data.',
        'INTERNAL_SERVER_ERROR',
        HttpStatus.INTERNAL_SERVER_ERROR,
      );
    }
  }

  public async courseInProgress(
    request: any,
    searchFilter: any,
    response: Response,
  ) {
    try {
      //userId
      let userIdArray = searchFilter?.userId;
      let userList = [];
      for (let i = 0; i < userIdArray.length; i++) {
        let userId = userIdArray[i];
        //get course id
        const result = await this.dataSource.query(
          `SELECT ct."courseId"
          FROM public.content_tracking ct
          JOIN public.content_tracking_details ctd
            ON ct."contentTrackingId" = ctd."contentTrackingId"
          WHERE ct."userId"=$1
            AND NOT EXISTS (
              SELECT 1
              FROM public.content_tracking_details ctd2
              WHERE ctd2."contentTrackingId" = ct."contentTrackingId"
                AND ctd2."eid" = 'END'
            )
          ORDER BY ctd."updatedOn" DESC
          LIMIT 10;`,
          [userId],
        );
        let seen = new Set();
        let uniqueCourseIds = [];
        if (result && result.length > 0) {
          result.forEach((item) => {
            if (!seen.has(item.courseId)) {
              seen.add(item.courseId);
              uniqueCourseIds.push(item);
            }
          });
        }
        userList.push({ userId: userId, courseIdList: uniqueCourseIds });
      }
      this.loggerService.log('success', 'courseinprogress');
      return response.status(200).send({
        success: true,
        message: 'success',
        data: userList,
      });
    } catch (e) {
      const errorMessage = e.message || 'Internal Server Error';
      this.loggerService.log(errorMessage, errorMessage, 'courseinprogress');
      return response.status(500).send({
        success: false,
        message: errorMessage,
        data: {},
      });
    }
  }

  private async publishContentTrackingEvent(
    eventType: 'created' | 'updated' | 'deleted',
    contentTrackingId: string,
    apiId: string,
    newDetailsOnly?: any[], // Add parameter for new details
    tenantId?: string // Add parameter for tenantId
  ): Promise<void> {
    try {
      let trackingData: any = {};
      
      if (eventType === 'deleted') {
        trackingData = {
          contentTrackingId,
          deletedAt: new Date().toISOString(),
          tenantId: tenantId
        };
      } else {
        try {
          const contentData = await this.contentTrackingRepository.findOne({
            where: { contentTrackingId }
          });

          // Use only new details if provided, otherwise get recent details from last 5 minutes
          let contentDetailsData;
          if (newDetailsOnly && newDetailsOnly.length > 0) {
            contentDetailsData = newDetailsOnly;
          } else {
            // Fallback: Get only details from the last 5 minutes to avoid historical accumulation
            const fiveMinutesAgo = new Date(Date.now() - 5 * 60 * 1000);
            contentDetailsData = await this.contentTrackingDetailRepository.find({
              where: { 
                contentTrackingId,
                createdOn: MoreThan(fiveMinutesAgo)
              },
              order: { createdOn: 'DESC' }
            });
          }

          trackingData = {
            ...contentData,
            details: contentDetailsData,
            tenantId: tenantId || contentData?.tenantId || null
          };
        } catch (error) {
          trackingData = { contentTrackingId };
        }
      }
            
      await this.kafkaService.publishContentTrackingEvent(eventType, trackingData, contentTrackingId);
    } catch (error) {
      // Handle/log error silently to not break the main flow
      this.loggerService.error(`Failed to publish content tracking event: ${error.message}`, error.stack, apiId);
    }
  }
}
