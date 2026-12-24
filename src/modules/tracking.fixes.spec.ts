import { TrackingContentService } from './tracking_content/tracking_content.service';
import { TrackingAssessmentService } from './tracking_assessment/tracking_assessment.service';
import { UserCertificateService } from './user_certificate/user_certificate.service.';
import { DEFAULT_MULTI_ATTEMPT_ASSESSMENT_IDS, parseMultiAttemptIds } from './tracking_assessment/multi-attempt-assessments';

// Tests for the Aurora cleanup fixes. No database is used: repositories and the
// DataSource are replaced with jest mocks.

const INJECTION = "x') OR 1=1 --";
const TENANT = '11111111-1111-4111-8111-111111111111';
const USER = '22222222-2222-4222-8222-222222222222';

const logger = () => ({ log: jest.fn(), error: jest.fn(), warn: jest.fn() }) as any;
const res = () => {
  const r: any = { status: jest.fn(), json: jest.fn(), send: jest.fn() };
  r.status.mockReturnValue(r);
  return r;
};
const config = (values: Record<string, string> = {}) =>
  ({ get: (key: string, fallback?: any) => values[key] ?? fallback }) as any;
const repo = (overrides: Record<string, any> = {}) =>
  ({
    findOne: jest.fn().mockResolvedValue(null),
    find: jest.fn().mockResolvedValue([]),
    save: jest.fn(async (x) => ({ assessmentTrackingId: 'new-id', ...x })),
    delete: jest.fn().mockResolvedValue({ affected: 0 }),
    ...overrides,
  }) as any;
const kafka = () => ({ publishTrackingEvent: jest.fn().mockResolvedValue(true) }) as any;

describe('SQL injection: status queries bind IDs as parameters', () => {
  it('content status: IDs are passed as array parameters, never pasted into the SQL', async () => {
    const dataSource = { query: jest.fn().mockResolvedValue([]) } as any;
    const svc = new TrackingContentService(repo(), repo(), config(), {} as any, dataSource, logger(), kafka());
    await svc.searchStatusContentTracking(
      { headers: { tenantid: TENANT } },
      { userId: [USER], courseId: [INJECTION], unitId: ['u1'], contentId: ['c1'] },
      res(),
    );
    const [sql, params] = dataSource.query.mock.calls[0];
    expect(sql).not.toContain(INJECTION);
    expect(sql).toContain('= ANY($3::text[])');
    expect(params).toEqual([USER, TENANT, [INJECTION], ['u1'], ['c1']]);
  });

  it('assessment status: IDs are passed as array parameters, never pasted into the SQL', async () => {
    const dataSource = { query: jest.fn().mockResolvedValue([]) } as any;
    const svc = new TrackingAssessmentService(
      repo(), repo(), repo(), repo(), config(), {} as any, dataSource, logger(), kafka(), {} as any,
    );
    await svc.searchStatusAssessmentTracking(
      { headers: { tenantid: TENANT } },
      { userId: [USER], courseId: ['course'], unitId: ['unit'], contentId: [INJECTION] },
      res(),
    );
    const [sql, params] = dataSource.query.mock.calls[0];
    expect(sql).not.toContain(INJECTION);
    expect(params).toEqual([USER, TENANT, ['course'], ['unit'], [INJECTION]]);
  });
});

describe('createAssessmentTracking', () => {
  const build = (assessmentRepo: any, scoreRepo: any, settings: Record<string, string> = {}) =>
    new TrackingAssessmentService(
      assessmentRepo, scoreRepo, repo(), repo(), config(settings), {} as any, {} as any, logger(), kafka(), {} as any,
    );
  const dto = (extra: any = {}) => ({
    userId: USER,
    courseId: 'do_1',
    unitId: 'do_1',
    contentId: 'do_1',
    attemptId: 'a1',
    totalMaxScore: 10,
    totalScore: 5,
    timeSpent: 60,
    assessmentSummary: [{ data: [{ item: { id: 'q1', maxscore: 1 }, score: 1, pass: 'Yes' }] }],
    ...extra,
  });

  it('Manual submission with no earlier record is saved as a new record (used to crash)', async () => {
    const assessmentRepo = repo();
    const r = res();
    await build(assessmentRepo, repo()).createAssessmentTracking({ tenantId: TENANT }, dto({ submitedBy: 'Manual' }) as any, r);
    expect(r.status).toHaveBeenCalledWith(201);
    expect(assessmentRepo.save).toHaveBeenCalledTimes(1);
    // the lookup for an earlier record is scoped to the tenant
    expect(assessmentRepo.findOne.mock.calls[0][0].where.tenantId).toBe(TENANT);
  });

  it('saves score details even when a question has no resvalues (used to drop them all)', async () => {
    const scoreRepo = repo();
    await build(repo(), scoreRepo).createAssessmentTracking({ tenantId: TENANT }, dto() as any, res());
    const saved = scoreRepo.save.mock.calls[0][0];
    expect(saved).toHaveLength(1);
    expect(saved[0]).toMatchObject({ questionId: 'q1', feedback: undefined });
  });

  it('standalone assessment: second attempt rejected unless listed in MULTI_ATTEMPT_ASSESSMENT_IDS', async () => {
    const existing = repo({ findOne: jest.fn().mockResolvedValue({ assessmentTrackingId: 'old' }) });
    const rejected = res();
    await build(existing, repo()).createAssessmentTracking({ tenantId: TENANT }, dto() as any, rejected);
    expect(rejected.status).toHaveBeenCalledWith(400);

    const allowed = res();
    await build(existing, repo(), { MULTI_ATTEMPT_ASSESSMENT_IDS: 'do_9, do_1' })
      .createAssessmentTracking({ tenantId: TENANT }, dto() as any, allowed);
    expect(allowed.status).toHaveBeenCalledWith(201);
  });

  it('SCP Eligibility Tests allow a second attempt by default (no env set)', async () => {
    const scpTest = 'do_214641047237533696112403';
    const existing = repo({ findOne: jest.fn().mockResolvedValue({ assessmentTrackingId: 'old' }) });
    const allowed = res();
    await build(existing, repo())
      .createAssessmentTracking({ tenantId: TENANT }, dto({ courseId: scpTest, unitId: scpTest, contentId: scpTest }) as any, allowed);
    expect(allowed.status).toHaveBeenCalledWith(201);
  });

  it('MULTI_ATTEMPT_ASSESSMENT_IDS replaces the default list', () => {
    expect(parseMultiAttemptIds('')).toEqual(DEFAULT_MULTI_ATTEMPT_ASSESSMENT_IDS);
    expect(DEFAULT_MULTI_ATTEMPT_ASSESSMENT_IDS).toHaveLength(16);
    expect(parseMultiAttemptIds(' do_9 , do_8 ')).toEqual(['do_9', 'do_8']);
  });
});

describe('certificate search filters', () => {
  const qb = () => {
    const b: any = { andWhere: jest.fn(), getCount: jest.fn().mockResolvedValue(0) };
    b.andWhere.mockReturnValue(b);
    ['skip', 'take', 'orderBy', 'limit', 'offset'].forEach((m) => (b[m] = jest.fn().mockReturnValue(b)));
    b.getMany = jest.fn().mockResolvedValue([]);
    return b;
  };

  it('rejects unknown filter keys before building SQL (key injection)', async () => {
    const b = qb();
    const svc = new UserCertificateService({ createQueryBuilder: () => b } as any, logger(), config(), kafka());
    const r = res();
    await svc.searchUsersCourses({ filters: { ['status = status OR 1=1 --']: 'x' } }, r, { tenantId: TENANT });
    expect(r.status).toHaveBeenCalledWith(400);
    expect(b.andWhere).toHaveBeenCalledTimes(1); // only the header tenant condition
  });

  it('ignores a tenantId filter so it cannot replace the header tenant', async () => {
    const b = qb();
    const svc = new UserCertificateService({ createQueryBuilder: () => b } as any, logger(), config(), kafka());
    await svc.searchUsersCourses(
      { filters: { tenantId: '99999999-9999-4999-8999-999999999999', userId: USER } },
      res(),
      { tenantId: TENANT },
    );
    const tenantParams = b.andWhere.mock.calls.map((c) => c[1]?.tenantId).filter(Boolean);
    expect(tenantParams).toEqual([TENANT]);
  });
});

describe('assessment list', () => {
  it('includes rows where showFlag is NULL (only showFlag = false is hidden)', async () => {
    const assessmentRepo = repo({ findAndCount: jest.fn().mockResolvedValue([[], 0]) });
    const svc = new TrackingAssessmentService(
      assessmentRepo, repo(), repo(), repo(), config(), {} as any, {} as any, logger(), kafka(), {} as any,
    );
    await svc.searchAssessmentRecords({ headers: { tenantid: TENANT } }, { filters: { userId: USER } } as any, res());
    const where = assessmentRepo.findAndCount.mock.calls[0][0].where;
    expect(Array.isArray(where)).toBe(true);
    expect(where.map((w) => w.showFlag._type)).toEqual(['not', 'isNull']);
    where.forEach((w) => expect(w).toMatchObject({ userId: USER, tenantId: TENANT }));
  });
});
