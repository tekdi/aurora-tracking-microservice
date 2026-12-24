import { MigrationInterface, QueryRunner } from 'typeorm';

/**
 * Adds the content tracking indexes declared on the entities
 * (tracking-content-entity.ts, tracking-content-details-entity.ts). They speed
 * up the course status queries.
 *
 * On a large existing table, creating an index blocks writes to that table
 * while it is built: run this migration on QA/production at a quiet time.
 */
export class AddTrackingIndexes1797465600001 implements MigrationInterface {
  name = 'AddTrackingIndexes1797465600001';

  public async up(queryRunner: QueryRunner): Promise<void> {
    const indexes = [
      `CREATE INDEX IF NOT EXISTS idx_content_tracking_user_course_tenant ON public.content_tracking ("userId", "courseId", "tenantId")`,
      `CREATE INDEX IF NOT EXISTS idx_content_tracking_user_tenant ON public.content_tracking ("userId", "tenantId")`,
      `CREATE INDEX IF NOT EXISTS idx_content_tracking_course_tenant ON public.content_tracking ("courseId", "tenantId")`,
      `CREATE INDEX IF NOT EXISTS idx_content_tracking_created_on ON public.content_tracking ("createdOn")`,
      `CREATE INDEX IF NOT EXISTS idx_content_tracking_details_tracking_id ON public.content_tracking_details ("contentTrackingId")`,
      `CREATE INDEX IF NOT EXISTS idx_content_tracking_details_user_id ON public.content_tracking_details ("userId")`,
      `CREATE INDEX IF NOT EXISTS idx_content_tracking_details_eid ON public.content_tracking_details (eid)`,
    ];
    for (const sql of indexes) {
      await queryRunner.query(sql);
    }
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    for (const name of [
      'idx_content_tracking_details_eid',
      'idx_content_tracking_details_user_id',
      'idx_content_tracking_details_tracking_id',
      'idx_content_tracking_created_on',
      'idx_content_tracking_course_tenant',
      'idx_content_tracking_user_tenant',
      'idx_content_tracking_user_course_tenant',
    ]) {
      await queryRunner.query(`DROP INDEX IF EXISTS public.${name}`);
    }
  }
}
