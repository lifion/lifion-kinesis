import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { S3, mockClear } from '@aws-sdk/client-s3';

import S3Client from './s3-client';
import { reportError, reportResponse } from './stats';
import { getStackObj } from './utils';

vi.mock('./stats');
vi.mock('./utils', async () => {
  const utils = await vi.importActual('./utils');
  return { ...utils, getStackObj: vi.fn((...args) => utils.getStackObj(...args)) };
});

async function getRejectionStack(promise) {
  try {
    await promise;
  } catch (err) {
    return err.stack;
  }
  return undefined;
}

describe('lib/s3-client', () => {
  const warn = vi.fn();
  const logger = { warn };

  afterEach(() => {
    warn.mockClear();
  });

  test('the module exports the expected', () => {
    expect(S3Client).toEqual(expect.any(Function));
    expect(S3Client).toThrow('Class constructor');
    expect(Object.getOwnPropertyNames(S3Client.prototype)).toEqual([
      'constructor',
      'createBucket',
      'getBucketLifecycleConfiguration',
      'getBucketTagging',
      'getObject',
      'headBucket',
      'putBucketLifecycleConfiguration',
      'putBucketTagging',
      'putObject'
    ]);
  });

  test('new instances of the module wrap instances of the AWS S3 client', () => {
    const options = { bucketName: 'test bucket name', foo: 'bar', logger };
    const client = new S3Client(options);

    expect(client).toBeDefined();
    expect(S3).toHaveBeenCalledWith({ foo: 'bar' });
  });

  describe.each`
    methodName                           | isRetriable | expectedRetries | defaultValue      | notFoundErrorCode
    ${'createBucket'}                    | ${false}    | ${0}            | ${null}           | ${null}
    ${'getBucketLifecycleConfiguration'} | ${true}     | ${1}            | ${{ Rules: [] }}  | ${'NoSuchLifecycleConfiguration'}
    ${'getBucketTagging'}                | ${true}     | ${1}            | ${{ TagSet: [] }} | ${'NoSuchTagSet'}
    ${'getObject'}                       | ${true}     | ${2}            | ${null}           | ${null}
    ${'headBucket'}                      | ${true}     | ${2}            | ${null}           | ${null}
    ${'putBucketLifecycleConfiguration'} | ${true}     | ${2}            | ${null}           | ${null}
    ${'putBucketTagging'}                | ${true}     | ${2}            | ${null}           | ${null}
    ${'putObject'}                       | ${true}     | ${2}            | ${null}           | ${null}
  `(
    '$methodName',
    ({ defaultValue, expectedRetries, isRetriable, methodName, notFoundErrorCode }) => {
      const options = { bucketName: 'test bucket name', logger };
      const client = new S3Client(options);
      const sdkClient = new S3();
      const error = Object.assign(new Error('foo'), { code: 'MissingRequiredParameter' });

      beforeEach(() => {
        mockClear();
        sdkClient[methodName].mockClear();
      });

      test(`calls the wrapped AWS SDK method ${methodName}`, async () => {
        const params = { foo: 'bar' };
        await client[methodName](params);
        expect(sdkClient[methodName]).toHaveBeenCalledWith(params);
        expect(reportResponse).toHaveBeenCalledWith('s3');
      });

      test(`throws exceptions from the wrapped SDK call`, async () => {
        sdkClient[methodName].mockImplementationOnce(() => {
          throw error;
        });

        await expect(client[methodName]({})).rejects.toThrow(error);
        expect(reportError).toHaveBeenCalledWith('s3', error);
        expect(warn).not.toHaveBeenCalled();
      });

      test(`throws exceptions from the wrapped SDK promise`, async () => {
        sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));

        await expect(client[methodName]({})).rejects.toThrow(error);
        expect(reportError).toHaveBeenCalledWith('s3', error);
        expect(warn).not.toHaveBeenCalled();
      });

      test(`throws exceptions with a debuggable stack trace`, async () => {
        sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));
        sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));

        const stackBefore = await getRejectionStack(client[methodName]({}));
        getStackObj.mockReturnValueOnce({ stack: '\n' });
        const stackAfter = await getRejectionStack(client[methodName]({}));

        expect(stackBefore).not.toEqual(stackAfter);
      });

      if (defaultValue) {
        test('defaults to a given default value for specific error codes', async () => {
          sdkClient[methodName].mockImplementationOnce(() =>
            Promise.reject(Object.assign(new Error('foo'), { code: notFoundErrorCode }))
          );
          sdkClient[methodName].mockImplementationOnce(() =>
            Promise.reject(Object.assign(new Error('foo'), { code: notFoundErrorCode }))
          );

          await expect(client[methodName]()).resolves.toEqual(defaultValue);
        });
      }

      if (isRetriable) {
        test(`retries errors from the wrapped SDK`, async () => {
          const sdkError = Object.assign(new Error('foo'), { code: notFoundErrorCode });
          sdkClient[methodName].mockImplementationOnce(() => Promise.reject(sdkError));
          sdkClient[methodName].mockImplementationOnce(() => Promise.resolve(defaultValue));

          const promise = client[methodName]({});

          await expect(promise).resolves.toEqual(defaultValue);
          expect(sdkClient[methodName]).toHaveBeenCalledTimes(expectedRetries);
          expect(reportError).toHaveBeenCalledWith('s3', sdkError);
          expect(warn).toHaveBeenCalledTimes(expectedRetries - 1);
        });
      }
    }
  );

  describe('getObject body coercion', () => {
    const client = new S3Client({ bucketName: 'test bucket name', logger });
    const sdkClient = new S3();

    beforeEach(() => {
      mockClear();
      sdkClient.getObject.mockClear();
    });

    test('coerces a streaming Body into a Buffer', async () => {
      sdkClient.getObject.mockImplementationOnce(() =>
        Promise.resolve({
          Body: { transformToByteArray: () => Promise.resolve(new Uint8Array([104, 105])) },
          ContentType: 'text/plain'
        })
      );
      const result = await client.getObject({ Bucket: 'b', Key: 'k' });
      expect(Buffer.isBuffer(result.Body)).toBe(true);
      expect(result.Body.toString()).toBe('hi');
    });

    test('leaves a non-streaming Body untouched', async () => {
      sdkClient.getObject.mockImplementationOnce(() =>
        Promise.resolve({ Body: 'already-a-string' })
      );
      const result = await client.getObject({ Bucket: 'b', Key: 'k' });
      expect(result.Body).toBe('already-a-string');
    });
  });
});
