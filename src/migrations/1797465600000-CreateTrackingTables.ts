import { MigrationInterface, QueryRunner } from 'typeorm';

/**
 * Creates the tracking service schema, matching the existing QA database.
 *
 * Every statement only creates what is missing, so running this against an
 * existing installation changes nothing and just records the migration.
 * Not copied from QA because nothing uses them: the "uuid-ossp" and
 * "postgres_fdw" extensions (postgres_fdw would also need a superuser).
 */
export class CreateTrackingTables1797465600000 implements MigrationInterface {
  name = 'CreateTrackingTables1797465600000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      DO $$ BEGIN
        CREATE TYPE public.evaluation_type AS ENUM ('AI', 'Online', 'Manual');
      EXCEPTION WHEN duplicate_object THEN NULL;
      END $$;
    `);
    await queryRunner.query(`
      DO $$ BEGIN
        CREATE TYPE public.status_type AS ENUM ('enrolled', 'inprogress', 'completed', 'viewCertificate');
      EXCEPTION WHEN duplicate_object THEN NULL;
      END $$;
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public."RolePermission" (
          "rolePermissionId" uuid DEFAULT gen_random_uuid() NOT NULL,
          module character varying NOT NULL,
          "apiPath" character varying NOT NULL,
          "roleTitle" character varying NOT NULL,
          "requestType" text[] NOT NULL,
          "createdAt" timestamp with time zone,
          "updatedAt" timestamp with time zone,
          "createdBy" uuid,
          "updatedBy" uuid,
          CONSTRAINT "RolePermission_pkey" PRIMARY KEY ("rolePermissionId")
      );
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public.answersheet_submissions (
          id uuid DEFAULT gen_random_uuid() NOT NULL,
          user_id text NOT NULL,
          question_set_id text NOT NULL,
          file_urls text[] NOT NULL,
          status text DEFAULT 'RECEIVED'::text NOT NULL,
          metadata jsonb,
          results_history jsonb,
          created_at timestamp without time zone DEFAULT now(),
          updated_at timestamp without time zone DEFAULT now(),
          response_message text,
          created_by character varying,
          updated_by character varying,
          parent_id text,
          CONSTRAINT answersheet_submissions_status_check CHECK ((status = ANY (ARRAY['RECEIVED'::text, 'PROCESSING'::text, 'COMPLETED'::text, 'FAILED'::text]))),
          CONSTRAINT answersheet_submissions_pkey PRIMARY KEY (id)
      );
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public.assessment_generate_tracker (
          id uuid DEFAULT gen_random_uuid() NOT NULL,
          question_set_id text NOT NULL,
          assessment_mode text NOT NULL,
          status text DEFAULT 'INITIATED'::text NOT NULL,
          response_message text,
          metadata jsonb,
          created_at timestamp without time zone DEFAULT now(),
          updated_at timestamp without time zone DEFAULT now(),
          created_by character varying,
          updated_by character varying,
          CONSTRAINT assessment_generate_tracker_assessment_mode_check CHECK ((assessment_mode = ANY (ARRAY['ONLINE'::text, 'OFFLINE'::text]))),
          CONSTRAINT assessment_generate_tracker_status_check CHECK ((status = ANY (ARRAY['INITIATED'::text, 'PROCESSING'::text, 'COMPLETED'::text, 'FAILED'::text]))),
          CONSTRAINT assessment_generate_tracker_pkey PRIMARY KEY (id)
      );
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public.assessment_tracking (
          "assessmentTrackingId" uuid DEFAULT gen_random_uuid() NOT NULL,
          "userId" uuid,
          "courseId" character varying(255),
          "contentId" character varying(255),
          "attemptId" character varying(255),
          "createdOn" timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
          "lastAttemptedOn" timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
          "assessmentSummary" jsonb,
          "totalMaxScore" double precision,
          "totalScore" double precision,
          "updatedOn" timestamp with time zone DEFAULT now(),
          "timeSpent" numeric,
          "unitId" character varying(255),
          "showFlag" boolean,
          "submitedBy" text,
          "tenantId" uuid,
          "evaluatedBy" public.evaluation_type,
          CONSTRAINT assessment_tracking_pkey PRIMARY KEY ("assessmentTrackingId")
      );
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public.assessment_tracking_score_detail (
          id uuid DEFAULT gen_random_uuid() NOT NULL,
          "userId" uuid NOT NULL,
          "assessmentTrackingId" uuid NOT NULL,
          "questionId" text,
          pass text,
          "sectionId" text,
          "resValue" text,
          duration integer,
          score character varying,
          "maxScore" integer,
          "queTitle" text,
          feedback text,
          CONSTRAINT assessment_tracking_score_detail_pkey PRIMARY KEY (id)
      );
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public.content_tracking (
          "contentTrackingId" uuid DEFAULT gen_random_uuid() NOT NULL,
          "userId" uuid,
          "courseId" character varying(255),
          "contentId" character varying(255),
          "contentType" character varying(255),
          "contentMime" character varying(255),
          "createdOn" timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
          "lastAccessOn" timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
          "updatedOn" timestamp with time zone DEFAULT now(),
          "unitId" character varying(255),
          "tenantId" uuid,
          "resumeData" double precision,
          CONSTRAINT content_tracking_pkey PRIMARY KEY ("contentTrackingId")
      );
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public.content_tracking_details (
          id uuid DEFAULT gen_random_uuid() NOT NULL,
          "contentTrackingId" uuid NOT NULL,
          "userId" uuid,
          eid character varying(255),
          edata jsonb,
          duration numeric,
          mode character varying(255),
          pageid character varying(255),
          type character varying(255),
          subtype character varying(255),
          summary jsonb,
          progress numeric,
          "createdOn" timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
          "updatedOn" timestamp with time zone DEFAULT now(),
          CONSTRAINT content_tracking_details_pkey PRIMARY KEY (id)
      );
    `);
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public.user_course_certificate (
          "usercertificateId" uuid DEFAULT gen_random_uuid() NOT NULL,
          "userId" uuid NOT NULL,
          "courseId" character varying NOT NULL,
          "certificateId" character varying,
          status public.status_type NOT NULL,
          "issuedOn" timestamp with time zone,
          "createdOn" timestamp with time zone,
          "updatedOn" timestamp with time zone,
          "tenantId" uuid,
          "createdBy" character varying(255),
          "completedOn" timestamp with time zone,
          "completionPercentage" integer,
          "lastReadContentId" character varying(255),
          "lastReadContentStatus" integer,
          progress integer,
          CONSTRAINT user_course_certificate_pkey PRIMARY KEY ("usercertificateId")
      );
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE IF EXISTS public.user_course_certificate`);
    await queryRunner.query(`DROP TABLE IF EXISTS public.content_tracking_details`);
    await queryRunner.query(`DROP TABLE IF EXISTS public.content_tracking`);
    await queryRunner.query(`DROP TABLE IF EXISTS public.assessment_tracking_score_detail`);
    await queryRunner.query(`DROP TABLE IF EXISTS public.assessment_tracking`);
    await queryRunner.query(`DROP TABLE IF EXISTS public.assessment_generate_tracker`);
    await queryRunner.query(`DROP TABLE IF EXISTS public.answersheet_submissions`);
    await queryRunner.query(`DROP TABLE IF EXISTS public."RolePermission"`);
    await queryRunner.query(`DROP TYPE IF EXISTS public.status_type`);
    await queryRunner.query(`DROP TYPE IF EXISTS public.evaluation_type`);
  }
}
