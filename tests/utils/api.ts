import axios, { AxiosInstance, AxiosResponse } from 'axios';
import dotenv from 'dotenv';

dotenv.config({ path: `.env`, quiet: true });

const { APP_URL } = process.env;

class API {
  private client: AxiosInstance;

  constructor() {
    this.client = axios.create({
      baseURL: APP_URL,
      validateStatus: () => true,
      headers: {
        'Content-Type': 'application/json',
      },
    });
  }

  async health(headers: any = {}): Promise<AxiosResponse<any>> {
    return this.client.get('health', { headers });
  }

  async metrics(headers: any = {}): Promise<AxiosResponse<string>> {
    return this.client.get('metrics', { headers, responseType: 'text' });
  }
}

export default new API();
