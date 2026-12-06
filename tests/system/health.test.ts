import HttpStatusCodes from 'http-status-codes';
import API from '../utils/api';

describe('When sending request to GET /health', function () {
  it('should return 200 OK', async function () {
    const { status, data: body } = await API.health();

    expect({ status, body }).toMatchObject({
      status: HttpStatusCodes.OK,
      body: {
        status: 'OK',
        dependencies: [],
      },
    });
  });
});
