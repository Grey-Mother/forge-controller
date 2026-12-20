// NOTE: what a forge-api request reads, named in its no-answer log.
export type Lookup = 'ticket';

// NOTE: why forge-api gave no answer, as logged.
export interface NoAnswer {
  code?: string;
  message?: string;
}
