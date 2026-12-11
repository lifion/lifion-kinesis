import { afterEach, beforeAll, beforeEach, describe, expect, test, vi } from 'vitest';
import {
  Kinesis,
  mockClear,
  waitUntilStreamExists,
  waitUntilStreamNotExists
} from '@aws-sdk/client-kinesis';

import { reportError, reportRecordSent, reportResponse } from './stats';
import KinesisClient from './kinesis-client';
import { getStackObj } from './utils';

vi.mock('./stats');

vi.mock('./utils', async () => {
  const utils = await vi.importActual('./utils');
  return { ...utils, getStackObj: vi.fn((...args) => utils.getStackObj(...args)) };
});

const mocked = { seqNum: 0 };

function putTwoRecords(params) {
  let FailedRecordCount = 0;
  const Records = [];
  for (let i = 0; i < params.Records.length; i += 1) {
    if (i > 1) {
      FailedRecordCount += 1;
      Records.push({ ErrorCode: 'ProvisionedThroughputExceededException' });
    } else {
      Records.push({ SequenceNumber: mocked.seqNum.toString() });
      mocked.seqNum += 1;
    }
  }
  return Promise.resolve({ EncryptionType: 'foo', FailedRecordCount, Records });
}

async function getRejectionStack(promise) {
  try {
    await promise;
  } catch (err) {
    return err.stack;
  }
  return undefined;
}

describe('lib/kinesis-client', () => {
  const debug = vi.fn();
  const warn = vi.fn();
  const logger = { debug, warn };

  let client;
  let error;
  let sdkClient;

  function recreateClients() {
    client = new KinesisClient({ logger, streamName: 'test-stream' });
    sdkClient = new Kinesis();
  }

  afterEach(() => {
    mockClear();
    reportError.mockClear();
    reportResponse.mockClear();
    warn.mockClear();
    reportRecordSent.mockClear();
    mocked.seqNum = 0;
  });

  test('the module exports the expected', () => {
    expect(KinesisClient).toEqual(expect.any(Function));
    expect(KinesisClient).toThrow('Class constructor');
    expect(Object.getOwnPropertyNames(KinesisClient.prototype)).toEqual([
      'constructor',
      'stop',
      'getCredentials',
      'addTagsToStream',
      'createStream',
      'deregisterStreamConsumer',
      'describeStream',
      'describeStreamSummary',
      'getRecords',
      'getShardIterator',
      'isEndpointLocal',
      'listShards',
      'listStreamConsumers',
      'listTagsForStream',
      'putRecord',
      'putRecords',
      'registerStreamConsumer',
      'startStreamEncryption',
      'waitFor'
    ]);
  });

  test('new instances of the module wrap instances of the AWS Kinesis client', () => {
    const awsOptions = { foo: 'bar' };
    client = new KinesisClient({ awsOptions });
    expect(client).toBeDefined();
    expect(Kinesis).toHaveBeenCalledWith(awsOptions);
  });

  test('getCredentials resolves the credentials the client is configured with', async () => {
    recreateClients();
    await expect(client.getCredentials()).resolves.toEqual({
      accessKeyId: 'resolved-access-key-id',
      secretAccessKey: 'resolved-secret-access-key',
      sessionToken: 'resolved-session-token'
    });
  });

  test('stop makes retriable calls bail out instead of retrying', async () => {
    recreateClients();
    client.stop();
    await expect(client.getRecords({})).rejects.toThrow('The Kinesis client is stopped.');
    expect(sdkClient.getRecords).not.toHaveBeenCalled();
    expect(warn).not.toHaveBeenCalled();
  });

  test('retryOptions are merged into the retry behavior, overriding the defaults', async () => {
    const onRetry = vi.fn();
    client = new KinesisClient({ logger, retryOptions: { onRetry }, streamName: 'test-stream' });
    sdkClient = new Kinesis();
    error = Object.assign(new Error('foo'), { code: 'ProvisionedThroughputExceededException' });
    sdkClient.getRecords.mockImplementationOnce(() => Promise.reject(error));
    await expect(client.getRecords({})).resolves.toEqual({});
    expect(onRetry).toHaveBeenCalled();
    expect(warn).not.toHaveBeenCalled();
  });

  describe.each`
    methodName                    | isRetriable
    ${'addTagsToStream'}          | ${false}
    ${'createStream'}             | ${false}
    ${'deregisterStreamConsumer'} | ${false}
    ${'describeStream'}           | ${true}
    ${'describeStreamSummary'}    | ${false}
    ${'getRecords'}               | ${true}
    ${'getShardIterator'}         | ${true}
    ${'listShards'}               | ${true}
    ${'listStreamConsumers'}      | ${true}
    ${'listTagsForStream'}        | ${true}
    ${'putRecord'}                | ${true}
    ${'putRecords'}               | ${false}
    ${'registerStreamConsumer'}   | ${false}
    ${'startStreamEncryption'}    | ${false}
  `('$methodName', ({ isRetriable, methodName }) => {
    beforeAll(recreateClients);

    test(`${methodName} calls the wrapped AWS SDK method`, async () => {
      const params = methodName === 'putRecords' ? { Records: [] } : { foo: 'bar' };
      await client[methodName](params);
      expect(sdkClient[methodName]).toHaveBeenCalledWith(params);
      expect(reportResponse).toHaveBeenCalledWith('kinesis', 'test-stream');
    });

    test(`${methodName} throws exceptions from the wrapped SDK call`, async () => {
      error = Object.assign(new Error('foo'), { code: 'MissingRequiredParameter' });
      sdkClient[methodName].mockImplementationOnce(() => {
        throw error;
      });
      await expect(client[methodName]({})).rejects.toThrow(error);
      expect(reportError).toHaveBeenCalledWith('kinesis', error, 'test-stream');
      expect(warn).not.toHaveBeenCalled();
    });

    test(`${methodName} throws exceptions from the wrapped SDK promise`, async () => {
      error = Object.assign(new Error('foo'), { code: 'MissingRequiredParameter' });
      sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));
      await expect(client[methodName]({})).rejects.toThrow(error);
      expect(reportError).toHaveBeenCalledWith('kinesis', error, 'test-stream');
      expect(warn).not.toHaveBeenCalled();
    });

    test(`${methodName} throws exceptions with a debuggable stack trace`, async () => {
      error = Object.assign(new Error('foo'), { code: 'MissingRequiredParameter' });
      sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));
      const stackBefore = await getRejectionStack(client[methodName]({}));

      client = new KinesisClient({ logger, streamName: 'test-stream' });
      sdkClient = new Kinesis();

      sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));
      getStackObj.mockReturnValueOnce({ stack: '\n' });
      const stackAfter = await getRejectionStack(client[methodName]({}));

      expect(stackBefore).not.toEqual(stackAfter);
    });

    if (isRetriable) {
      test(`${methodName} retries errors from the wrapped SDK`, async () => {
        error = Object.assign(new Error('foo'), { code: 'ProvisionedThroughputExceededException' });
        sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));
        const promise = client[methodName]({});
        await expect(promise).resolves.toEqual({});
        expect(sdkClient[methodName]).toHaveBeenCalledTimes(2);
        expect(reportError).toHaveBeenCalledWith('kinesis', error, 'test-stream');
        expect(warn).toHaveBeenCalled();
      });

      test(`${methodName} retries errors from the wrapped SDK bug supresses logged warnings to debugs`, async () => {
        error = Object.assign(new Error('foo'), { code: 'ProvisionedThroughputExceededException' });
        sdkClient[methodName].mockImplementationOnce(() => Promise.reject(error));
        client = new KinesisClient({
          logger,
          streamName: 'test-stream',
          supressThroughputWarnings: true
        });
        const promise = client[methodName]({});
        await expect(promise).resolves.toEqual({});
        expect(sdkClient[methodName]).toHaveBeenCalledTimes(2);
        expect(reportError).toHaveBeenCalledWith('kinesis', error, 'test-stream');
        expect(debug).toHaveBeenCalled();
      });
    }

    if (methodName === 'createStream' || methodName === 'startStreamEncryption') {
      test(`${methodName} should succeed if the stream is already getting updated`, async () => {
        error = Object.assign(new Error('foo'), { code: 'ResourceInUseException' });
        sdkClient[methodName].mockImplementationOnce(() => {
          throw error;
        });
        await expect(client[methodName]({})).resolves.toBeUndefined();
        expect(reportError).toHaveBeenCalledWith('kinesis', error, 'test-stream');
        expect(warn).not.toHaveBeenCalled();
      });
    }

    if (methodName === 'startStreamEncryption') {
      test(`${methodName} should succeed if the operation is not supported`, async () => {
        error = Object.assign(new Error('foo'), { code: 'UnknownOperationException' });
        sdkClient[methodName].mockImplementationOnce(() => {
          throw error;
        });
        await expect(client[methodName]({})).resolves.toBeUndefined();
        expect(reportError).toHaveBeenCalledWith('kinesis', error, 'test-stream');
        expect(warn).not.toHaveBeenCalled();
      });
    }

    if (methodName === 'putRecords') {
      test('putRecords should retry failed records until it succeeds', async () => {
        sdkClient.putRecords.mockImplementationOnce(putTwoRecords);
        sdkClient.putRecords.mockImplementationOnce(putTwoRecords);
        await expect(
          client.putRecords({ Records: [{ Data: 'foo' }, { Data: 'bar' }, { Data: 'baz' }] })
        ).resolves.toEqual({
          EncryptionType: 'foo',
          Records: [{ SequenceNumber: '0' }, { SequenceNumber: '1' }, { SequenceNumber: '2' }]
        });
      });
    }

    if (methodName !== 'describeStreamSummary') {
      return;
    }

    test('describeStreamSummary should fallback to describeStream when operation is not supported', async () => {
      error = Object.assign(new Error('foo'), { code: 'UnknownOperationException' });
      sdkClient.describeStreamSummary.mockImplementationOnce(() => Promise.reject(error));

      const description = { foo: 'bar' };
      sdkClient.describeStream.mockImplementationOnce(() =>
        Promise.resolve({ StreamDescription: description })
      );

      await expect(client.describeStreamSummary()).resolves.toEqual({
        StreamDescriptionSummary: description
      });
    });

    test('describeStreamSummary should throw standard errors', async () => {
      error = new Error('foo');
      sdkClient.describeStreamSummary.mockImplementationOnce(() => Promise.reject(error));

      await expect(client.describeStreamSummary()).rejects.toEqual(error);
    });
  });

  describe('getRecords', () => {
    beforeEach(() => {
      mockClear();
      recreateClients();
    });

    test('coerces each record Data into a Buffer', async () => {
      sdkClient.getRecords.mockImplementationOnce(() =>
        Promise.resolve({
          Records: [{ Data: new Uint8Array([104, 105]) }, { SequenceNumber: '1' }]
        })
      );
      const result = await client.getRecords({ ShardIterator: 'it' });
      expect(Buffer.isBuffer(result.Records[0].Data)).toBe(true);
      expect(result.Records[0].Data.toString()).toBe('hi');
      expect(result.Records[1].Data).toBeUndefined();
    });
  });

  describe('waitFor', () => {
    beforeEach(() => {
      mockClear();
      recreateClients();
    });

    test('waitFor(streamExists) resolves with the waiter reason and reports a response', async () => {
      waitUntilStreamExists.mockResolvedValueOnce({
        reason: { StreamDescription: { foo: 'bar' } },
        state: 'SUCCESS'
      });
      await expect(client.waitFor('streamExists', { StreamName: 'x' })).resolves.toEqual({
        StreamDescription: { foo: 'bar' }
      });
      expect(waitUntilStreamExists).toHaveBeenCalledWith(
        { client: expect.anything(), maxWaitTime: expect.any(Number) },
        { StreamName: 'x' }
      );
      expect(reportResponse).toHaveBeenCalledWith('kinesis', 'test-stream');
    });

    test('waitFor(streamNotExists) uses the not-exists waiter', async () => {
      await client.waitFor('streamNotExists', { StreamName: 'x' });
      expect(waitUntilStreamNotExists).toHaveBeenCalled();
      expect(waitUntilStreamExists).not.toHaveBeenCalled();
    });

    test('waitFor reports and rethrows waiter errors', async () => {
      error = Object.assign(new Error('boom'), { code: 'X' });
      waitUntilStreamExists.mockRejectedValueOnce(error);
      await expect(client.waitFor('streamExists', {})).rejects.toThrow('boom');
      expect(reportError).toHaveBeenCalledWith('kinesis', error, 'test-stream');
    });
  });

  describe('isEndpointLocal', () => {
    test.each`
      endpoint               | expected | scenario
      ${undefined}           | ${false} | ${'no'}
      ${'http://localhost'}  | ${true}  | ${'a local'}
      ${'http://localstack'} | ${true}  | ${'a LocalStack'}
    `(
      'isEndpointLocal should return $expected with $scenario endpoint',
      ({ endpoint, expected }) => {
        client = new KinesisClient({ awsOptions: { endpoint } });
        expect(client.isEndpointLocal()).toBe(expected);
      }
    );
  });
});
