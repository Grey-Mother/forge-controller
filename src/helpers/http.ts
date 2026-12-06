import axios, { InternalAxiosRequestConfig, AxiosResponse, AxiosInstance, AxiosError } from 'axios';
import { RequestContext } from '../middlewares/context';
import { Common } from './constants';
import axiosRetry from 'axios-retry';
import { logger } from './logger';

declare module 'axios' {
  interface InternalAxiosRequestConfig {
    context?: RequestContext;
    metadata?: {
      start: number;
    };
  }

  interface AxiosRequestConfig {
    context?: RequestContext;
    metadata?: {
      start?: number;
    };
  }
}

export class HTTP {
  client: AxiosInstance;

  constructor({
    baseUrl,
    timeout,
    throwHttpErrors,
    retries,
  }: {
    baseUrl: string;
    timeout: number;
    throwHttpErrors?: boolean;
    retries?: number;
  }) {
    this.client = axios.create({
      baseURL: baseUrl,
      timeout,
      responseType: 'json',
      validateStatus: throwHttpErrors
        ? (status: number) => status >= 200 && status < 300
        : () => true,
    });

    if (retries) {
      axiosRetry(this.client, {
        retries,
        retryDelay: (retryNum: number): number => retryNum * 100, // Retry after 100ms, 200ms, 300ms, etc...
        retryCondition: (error: AxiosError): boolean => {
          const status: number | undefined = error?.response?.status;
          const shouldRetry: boolean = status && !isNaN(status) ? status >= 500 : false;

          return shouldRetry;
        },
      });
    }

    this.client.interceptors.request.use((request) => this.markRequestStart(request));
    this.client.interceptors.response.use((response) => this.logAxiosResponse(response));
  }

  private markRequestStart(request: InternalAxiosRequestConfig): InternalAxiosRequestConfig {
    request.metadata = { start: Date.now() };

    return request;
  }

  private logAxiosResponse(response: AxiosResponse): AxiosResponse {
    const { status, config, data: resData } = response;
    const { context, url, method, metadata, baseURL, data: reqData, headers } = config;
    const startTime: number = metadata?.start as number;
    const elapsed: number = Date.now() - startTime;

    const log = {
      request: {
        data: reqData,
        headers,
      },
      response: {
        status,
        data: resData,
      },
      context,
      method: method?.toUpperCase(),
      base_url: baseURL,
      url,
      elapsed,
    };

    logger.info(log, Common.OUTBOUND_REQUEST);

    return response;
  }

  get get() {
    return this.client.get;
  }

  get post() {
    return this.client.post;
  }

  get delete() {
    return this.client.delete;
  }
}
