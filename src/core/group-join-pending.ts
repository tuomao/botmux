import { randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, readdirSync, unlinkSync } from 'node:fs';
import { join } from 'node:path';
import { atomicWriteFileSync } from '../utils/atomic-write.js';
import { withFileLockSync } from '../utils/file-lock.js';
import { logger } from '../utils/logger.js';

export interface PendingGroupJoin {
  chatId: string;
  id: string;
  operatorOpenId?: string;
}

type GroupJoinRecord = PendingGroupJoin & { cancelled?: true };
const writeOptions = { durable: true, mode: 0o600, followTargetSymlink: false };

/** One request file per app/chat. Cleanup compares the captured generation, so
 * a late attempt cannot remove the request from a subsequent re-add. */
export function createPendingGroupJoinStore(dataDir: string, appId: string) {
  const directory = join(dataDir, 'pending-group-joins', `app-${encodeURIComponent(appId)}`);
  const pathFor = (chatId: string) => join(directory, `${encodeURIComponent(chatId)}.json`);

  function read(chatId: string): PendingGroupJoin | undefined {
    try {
      const request = JSON.parse(readFileSync(pathFor(chatId), 'utf8')) as GroupJoinRecord;
      if (request.chatId !== chatId || typeof request.id !== 'string' || !request.id
        || (request.cancelled !== undefined && request.cancelled !== true)
        || (request.operatorOpenId !== undefined && typeof request.operatorOpenId !== 'string')) {
        throw new Error('invalid pending group join');
      }
      return request.cancelled ? undefined : request;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
      throw error;
    }
  }

  return {
    read,
    enqueue(chatId: string, operatorOpenId?: string): PendingGroupJoin {
      mkdirSync(directory, { recursive: true, mode: 0o700 });
      const path = pathFor(chatId);
      return withFileLockSync(path, () => {
        const existing = read(chatId);
        if (existing) return existing;
        const request: PendingGroupJoin = { chatId, id: randomUUID(), operatorOpenId };
        atomicWriteFileSync(path, JSON.stringify(request), writeOptions);
        return request;
      });
    },
    list(): PendingGroupJoin[] {
      let files: string[];
      try {
        files = readdirSync(directory);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === 'ENOENT') return [];
        throw error;
      }
      const requests: PendingGroupJoin[] = [];
      for (const file of files) {
        if (!file.endsWith('.json')) continue;
        try {
          const request = read(decodeURIComponent(file.slice(0, -5)));
          if (request) requests.push(request);
        } catch (error) {
          logger.warn(`[auto-start:入群] cannot read pending request ${file}: ${error}`);
        }
      }
      return requests;
    },
    cancel(request: PendingGroupJoin): void {
      if (read(request.chatId)?.id !== request.id) return;
      const path = pathFor(request.chatId);
      withFileLockSync(path, () => {
        const current = read(request.chatId);
        if (current?.id !== request.id) return;
        // A failed unlink or restart after the write leaves an inert record.
        atomicWriteFileSync(path, JSON.stringify({ ...current, cancelled: true }), writeOptions);
        try {
          unlinkSync(path);
        } catch (error) {
          logger.warn(`[auto-start:入群] failed to remove cancelled request for ${request.chatId}: ${error}`);
        }
      });
    },
    remove(request: PendingGroupJoin): void {
      // Read first so an absent directory does not become a lock error.
      if (read(request.chatId)?.id !== request.id) return;
      const path = pathFor(request.chatId);
      withFileLockSync(path, () => {
        if (read(request.chatId)?.id === request.id) unlinkSync(path);
      });
    },
  };
}
