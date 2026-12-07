import HttpStatusCodes from 'http-status-codes';
import API from '../utils/api';

describe('When sending request to GET /metrics', function () {
  it('should return 200 OK', async function () {
    const { status, data: body } = await API.metrics();

    expect(status).toBe(HttpStatusCodes.OK);
    expect(body).toContain(
      '# HELP process_cpu_user_seconds_total Total user CPU time spent in seconds.',
    );
  });
});
