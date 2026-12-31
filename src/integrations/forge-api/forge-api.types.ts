// NOTE: what a forge-api request reads, named in its no-answer log.
export type Lookup = 'ticket' | 'budget';

// NOTE: why forge-api gave no answer, as logged.
export interface NoAnswer {
  code?: string;
  message?: string;
}

// NOTE: forge-api's `Budget` (GM-035): the controller reads only `allowed`.
export interface Budget {
  allowed: boolean;
}

// NOTE: an entry of the ticket's `runs`: the controller reads only these two fields.
export interface Run {
  id: string;
  status: string;
}

// NOTE: the log level of an answer forge-api gave but the controller cannot use.
export type FailureLevel = 'warn' | 'error';
