import inputValidation from 'openapi-validator-middleware';
import { join } from 'path';

const swaggerPath: string = join(__dirname, '../docs/swagger.yaml');

inputValidation.init(swaggerPath, {
  beautifyErrors: true,
  framework: 'koa',
});

export const validate = inputValidation.validate;
