// Standalone assessments allow one attempt, except the content IDs listed here.
// These are the Second Chance Program (SCP) Eligibility Tests: a learner gets
// 2 attempts, and the learner app shows 2 attempt slots.
// Set MULTI_ATTEMPT_ASSESSMENT_IDS (comma-separated) to replace this list.
export const DEFAULT_MULTI_ATTEMPT_ASSESSMENT_IDS: string[] = [
  'do_214641047237533696112403',
  'do_21455300455744307211',
  'do_21455436993148518414',
  'do_214555368719900672114',
  'do_214559580180119552128',
  'do_2145630448016506881127',
  'do_2145629965199851521118',
  'do_2145630432442531841126',
  'do_2145667708771205121545',
  'do_2145635671529390081247',
  'do_2145650405664604161354',
  'do_21455670560211763211',
  'do_21455438717647257619',
  'do_214641598595325952112559',
  'do_214678450894258176145',
  'do_21468636376466227211',
];

export function parseMultiAttemptIds(raw?: string): string[] {
  const ids = (raw || '')
    .split(',')
    .map((id) => id.trim())
    .filter(Boolean);
  return ids.length ? ids : DEFAULT_MULTI_ATTEMPT_ASSESSMENT_IDS;
}
