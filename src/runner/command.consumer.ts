import { CommandConsumerOptions, CommandParseResult, MalformedCommand } from './runner.types';
import { EachMessageConsumer } from '../integrations/kafka/kafka.consumer';
import { CommandLabels, MessageLog, StopCommand } from './runner.types';
import { JobsRepository } from '../integrations/k8s/k8s.jobs';
import { CommandConsumer } from '../helpers/constants';
import { commandsCounter } from './runner.metrics';
import { StationConsumer } from './runner.types';
import { parseCommand } from './command.message';
import { EachMessagePayload } from 'kafkajs';
import { logger } from '../helpers/logger';

// NOTE: wrapped, since kafkajs crashes for good on a raw TypeError, RangeError, ReferenceError or SyntaxError.
export class CommandError extends Error {
  override readonly name = 'CommandError';

  constructor(cause: unknown) {
    super(`Command failed: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
  }
}

function stopLog(
  { run_id: runId, ticket_id: ticketId, ticket_key: ticket, station, attempt, reason }: StopCommand,
  log: MessageLog,
): object {
  const fields: object = { ...log, runId, ticketId, ticket, station, attempt, reason };

  return fields;
}

// NOTE: safe to repeat: a redelivered stop finds no running Job and ends as not_found.
export class CommandHandler {
  constructor(
    private readonly jobs: Pick<JobsRepository, 'deleteRunning'>,
    private readonly commit: EachMessageConsumer['commit'],
  ) {}

  async handle({ topic, partition, message }: EachMessagePayload): Promise<void> {
    const log: MessageLog = { topic, partition, offset: message.offset };
    const command: CommandParseResult = parseCommand(message.value);
    const labels: CommandLabels = await this.run(command, log);

    commandsCounter.inc(labels);

    // NOTE: outside CommandError, so kafkajs sees the group errors it rejoins on.
    await this.commit(topic, partition, message.offset);
  }

  private async run(command: CommandParseResult, log: MessageLog): Promise<CommandLabels> {
    switch (command.kind) {
      case 'stop': {
        const labels: CommandLabels = await this.stop(command.data, log);

        return labels;
      }
      case 'unknown_type':
        logger.warn({ ...log, type: command.type }, 'Unknown station command; skipping it');

        return { type: 'unknown', result: 'unknown_type' };
      case 'malformed': {
        const { type, reason, detail }: MalformedCommand = command;

        logger.error({ ...log, type, reason, detail }, 'Malformed station command; dropping it');

        return { type, result: 'malformed' };
      }
      default: {
        const unhandled: never = command;

        return unhandled;
      }
    }
  }

  private async stop(command: StopCommand, log: MessageLog): Promise<CommandLabels> {
    const fields: object = stopLog(command, log);
    const jobs: string[] = await this.deleteJobs(command.run_id, fields);

    if (!jobs.length) {
      logger.info(fields, 'Stop command: the run has no running worker Job');

      return { type: 'stop', result: 'not_found' };
    }

    logger.info({ ...fields, jobs }, 'Stop command: worker Job deleted');

    return { type: 'stop', result: 'deleted' };
  }

  private async deleteJobs(runId: string, fields: object): Promise<string[]> {
    try {
      const jobs: string[] = await this.jobs.deleteRunning(runId);

      return jobs;
    } catch (err) {
      logger.error({ ...fields, err }, 'Stop command failed; offset not committed');

      throw new CommandError(err);
    }
  }
}

export function createCommandConsumer({ topic, jobs }: CommandConsumerOptions): StationConsumer {
  const handler: CommandHandler = new CommandHandler(
    jobs,
    (t: string, p: number, o: string): Promise<void> => consumer.commit(t, p, o),
  );

  const consumer: EachMessageConsumer = new EachMessageConsumer({
    name: CommandConsumer.NAME,
    topics: [topic],
    autoCommit: false,
    // NOTE: a partition with no committed offset would otherwise restart at its end and skip a stop.
    fromBeginning: true,
    processor: (payload: EachMessagePayload): Promise<void> => handler.handle(payload),
  });

  const client: StationConsumer = {
    shutdownPriority: CommandConsumer.SHUTDOWN_PRIORITY,
    run: (): Promise<void> => consumer.run(),
    close: (): Promise<void> => consumer.shutdown(),
  };

  return client;
}
