const test = require('tape');
const Influx = require('influx');
const consoleLogger = {error: console.error, info: console.log, debug: console.log};

const {
  writeCallCount,
  writeCallCountSP,
  writeCallCountApp,
  queryCallCounts,
  queryCallCountsSP,
  queryCallCountsApp,
  writeCdrs,
  queryCdrs,
  queryCdrsSP,
  writeAlerts,
  queryAlerts,
  queryAlertsSP,
  writeKrispUsage,
  AlertType
} = require('..')(consoleLogger, '127.0.0.1', {commitSize: 1});

test('write timeseries data', async(t) => {
  let result = await writeCdrs([{
    from: 'me',
    to: 'you',
    sip_callid: 'foo@127.0.0.1',
    sip_parent_callid: 'foo2@127.0.0.1',
    answered: true,
    duration: 22,
    attempted_at: new Date(Date.now() - (3600 * 1000)),
    answered_at: Date.now() - (3590 * 1000),
    terminated_at: Date.now(),
    termination_reason: 'caller hungup',
    direction: 'inbound',
    host: '10.10.100.1',
    remote_host: '10.10.100.8',
    trunk: 'device',
    service_provider_sid: 'zzzzz',
    account_sid: 'xxxx',
    recording_url: '/Accounts/12345/RecentCalls/54321/record'
  },
  {
    from: 'me2',
    to: 'you2',
    sip_callid: 'foo@127.0.0.1',
    sip_parent_callid: 'foo2@127.0.0.1',
    answered: false,
    duration: 20,
    attempted_at: new Date(Date.now() - (7200 * 1000)),
    answered_at: Date.now() - (7180 * 1000),
    terminated_at: Date.now(),
    termination_reason: 'caller hungup',
    direction: 'inbound',
    host: '10.10.100.1',
    remote_host: '10.10.100.8',
    trunk: 'twilio',
    service_provider_sid: 'zzzzz',
    account_sid: 'yyyy',
    call_sid: 'bar',
    application_sid: 'app-sid'
  }]);
  t.pass('wrote cdr');

  result = await queryCdrs({account_sid: 'xxxx', page: 1, page_size:25});
  //console.log(JSON.stringify(result));
  t.ok(result.data.length === 1, 'queried cdrs by account sid');
  t.ok(result.data[0].sip_parent_callid === 'foo2@127.0.0.1', 'sip_parent_callid successfully added');

  result = await queryCdrs({account_sid: 'xxxx', filter: 'a', page: 1, page_size:25});
  t.ok(result.data.length === 0, 'queried cdrs by from');
  result = await queryCdrs({account_sid: 'xxxx', filter: 'm', page: 1, page_size:25});
  t.ok(result.data.length === 1, 'queried cdrs by from');

  result = await queryCdrs({account_sid: 'xxxx', filter: 'a', page: 1, page_size:25});
  t.ok(result.data.length === 0, 'queried cdrs by to');
  result = await queryCdrs({account_sid: 'xxxx', filter: 'y', page: 1, page_size:25});
  t.ok(result.data.length === 1, 'queried cdrs by to');
  result = await queryCdrs({account_sid: 'yyyy', filter: 'bar', page: 1, page_size:25});
  t.ok(result.data.length === 1, 'queried cdrs by callSid');

  for (const filter of ['.', '.*', 'm|x', '(m)', '\\', '/', '\n']) {
    result = await queryCdrs({account_sid: 'xxxx', filter, page: 1, page_size:25});
    t.ok(result.data.length === 0, `filter ${JSON.stringify(filter)} is matched as plain text`);
  }

  result = await queryCdrs({account_sid: 'yyyy', trunk: 'twilio', page: 1, page_size:25});
  t.ok(result.data.length === 1, 'queried cdrs by trunk')

  result = await queryCdrsSP({service_provider_sid: 'zzzzz', page: 1, page_size:25});
  t.ok(result.data.length === 2, 'queried cdrs by service provider sid')

  result = await queryCdrsSP({service_provider_sid: 'zzzzz', filter: 'a', page: 1, page_size:25});
  t.ok(result.data.length === 0, 'queried cdrs by service provider sid and from')

  result = await queryCdrsSP({service_provider_sid: 'zzzzz', filter: 'me', page: 1, page_size:25});
  t.ok(result.data.length === 2, 'queried cdrs by service provider sid and from')

  result = await queryCdrsSP({service_provider_sid: 'zzzzz', filter: 'me2', page: 1, page_size:25});
  t.ok(result.data.length === 1, 'queried cdrs by service provider sid and from')

  result = await queryCdrsSP({service_provider_sid: 'zzzzz', filter: 'a', page: 1, page_size:25});
  t.ok(result.data.length === 0, 'queried cdrs by service provider sid and to')

  result = await queryCdrsSP({service_provider_sid: 'zzzzz', filter: 'you', page: 1, page_size:25});
  t.ok(result.data.length === 2, 'queried cdrs by service provider sid and to')

  result = await queryCdrsSP({service_provider_sid: 'zzzzz', filter: 'you2', page: 1, page_size:25});
  t.ok(result.data.length === 1, 'queried cdrs by service provider sid and ot')

  result = await writeAlerts([
    {
      alert_type: AlertType.WEBHOOK_STATUS_FAILURE,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      url: 'http://foo.bar',
      status: 404
    },
    {
      alert_type: AlertType.WEBHOOK_CONNECTION_FAILURE,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      url: 'http://foo.bar'
    },
    {
      alert_type: AlertType.WEBHOOK_AUTH_FAILURE,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      url: 'http://foo.bar'
    },
    {
      alert_type: AlertType.INVALID_APP_PAYLOAD,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      target_sid: 'zzzz',
      message: 'invalid app payload'
    },
    {
      alert_type: AlertType.TTS_NOT_PROVISIONED,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      vendor: 'google'
    },
    {
      alert_type: AlertType.STT_NOT_PROVISIONED,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      vendor: 'google'
    },
    {
      alert_type: AlertType.TTS_FAILURE,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      vendor: 'google'
    },
    {
      alert_type: AlertType.STT_FAILURE,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      vendor: 'google'
    },
    {
      alert_type: AlertType.NOISE_ISOLATION_NOT_PROVISIONED,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      vendor: 'kugelaudio'
    },
    {
      alert_type: AlertType.NOISE_ISOLATION_FAILURE,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      vendor: 'kugelaudio',
      label: 'clarity',
      detail: '-ERR connect failed'
    },
    {
      alert_type: AlertType.CARRIER_NOT_PROVISIONED,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
    },
    {
      alert_type: AlertType.SP_CALL_LIMIT,
      service_provider_sid: 'zzzzz',
      count: 50,
    },
    {
      alert_type: AlertType.ACCOUNT_CALL_LIMIT,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      count: 50,
    },
    {
      alert_type: AlertType.SP_DEVICE_LIMIT,
      service_provider_sid: 'zzzzz',
      count: 500,
    },
    {
      alert_type: AlertType.ACCOUNT_DEVICE_LIMIT,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      count: 250,
    },
    {
      alert_type: AlertType.ACCOUNT_API_LIMIT,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy',
      count: 120,
    },
    {
      alert_type: AlertType.SP_API_LIMIT,
      service_provider_sid: 'zzzzz',
      count: 300,
    }
  ]);
  t.pass('wrote alerts');

  result = await queryAlerts({account_sid: 'yyyy', page: 1, page_size: 25, days: 7});
  //console.log(JSON.stringify(result));
  t.ok(result.data.length === 14, 'queried alerts');
  t.ok(result.data[0].target_sid === null)
  t.ok(result.data.some((a) => a.message === 'noise isolation credentials for kugelaudio have not been provisioned'),
    'noise isolation not-provisioned message');
  t.ok(result.data.some((a) =>
    a.message === 'noise isolation with kugelaudio (label: clarity) failed to start: -ERR connect failed'),
  'noise isolation failure message');

  // Make sure that page, page_size and days support both string and int
  result = await queryAlerts({account_sid: 'yyyy', page: '1', page_size: '10', days: '7'});
  t.ok(result.data.length === 10, 'queried alerts');

  result = await queryAlerts({account_sid: 'yyyy', page: '2', page_size: '10', days: '7'});
  t.ok(result.data.length === 4, 'queried alerts');

  result = await queryAlerts({account_sid: 'yyyy', target_sid: 'zzzz', page: 1, page_size: 25, days: 7});
  t.ok(result.data.length === 1, 'queried alerts by target_sid');
  t.ok(result.data[0].target_sid === 'zzzz')

  result = await queryAlertsSP({service_provider_sid: 'zzzzz', page: 1, page_size: 25, days: 7});
  //console.log(result);
  t.ok(result.data.length === 17, 'queried alerts by service_provider_sid');

  /* regression: an alert with no resolvable message must not poison the write.
   * Previously `message: undefined` serialized to the bare token `undefined`
   * in line protocol and InfluxDB rejected the whole batch ("invalid boolean").
   * Distinct account_sids (a tag) so each is its own series and a shared
   * service_provider_sid that doesn't collide with the counts above. */
  await writeAlerts([
    {
      // ERROR_UPDATING_CALL with an undefined message + detail (the prod shape)
      alert_type: AlertType.ERROR_UPDATING_CALL,
      service_provider_sid: 'sp-guard',
      account_sid: 'acct-guard-1',
      message: undefined,
      detail: 'cannot read property foo of undefined',
      target_sid: 'call-guard'
    },
    {
      // ERROR_UPDATING_CALL with neither message nor detail (bare default)
      alert_type: AlertType.ERROR_UPDATING_CALL,
      service_provider_sid: 'sp-guard',
      account_sid: 'acct-guard-2'
    },
    {
      // an unknown alert_type with no message must still produce a valid write
      alert_type: 'some-unknown-alert-type',
      service_provider_sid: 'sp-guard',
      account_sid: 'acct-guard-3'
    }
  ]);
  t.pass('wrote alerts with undefined/missing message without poisoning the batch');

  result = await queryAlertsSP({service_provider_sid: 'sp-guard', page: 1, page_size: 25, days: 7});
  t.ok(result.data.length === 3, 'all three guard alerts were stored (write was not rejected)');
  t.ok(result.data.every((a) => typeof a.message === 'string' && a.message.length > 0),
    'every stored alert has a non-empty string message');

  result = await writeCallCount(
    {
      calls_in_progress: 49,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy'
    });
  result = await writeCallCount(
    {
      calls_in_progress: 50,
      service_provider_sid: 'zzzzz',
      account_sid: 'yyyy'
    });
  t.pass('wrote call counts for account');

  result = await writeCallCountSP(
    {
      calls_in_progress: 500,
      service_provider_sid: 'zzzzz'
    });
  result = await writeCallCountSP(
    {
      calls_in_progress: 501,
      service_provider_sid: 'zzzzz'
    });
  t.pass('wrote call counts for service provider');

  result = await writeCallCountApp(
    {
      calls_in_progress: 20,
      service_provider_sid: 'zzzzz',
      application_sid: 'zzzzz'
    });
  result = await writeCallCountApp(
    {
      calls_in_progress: 21,
      service_provider_sid: 'zzzzz',
      account_sid: 'zzzzz',
      application_sid: 'zzzzz'
    });
  t.pass('wrote call counts for application');

  result = await queryCallCountsSP({service_provider_sid: 'zzzzz', page: 1, page_size: 25, days: 7});
  //console.log(JSON.stringify(result));
  t.ok(result.data.length === 2, 'queried call counts by service provider sid');

  result = await queryCallCounts({account_sid: 'yyyy', page: 1, page_size: 25, days: 7});
  //console.log(JSON.stringify(result));
  t.ok(result.data.length === 2, 'queried call counts by account_sid');

  result = await queryCallCountsApp({application_sid: 'zzzzz', page: 1, page_size: 25, days: 7});
  //console.log(JSON.stringify(result));
  t.ok(result.data.length === 2 && result.data[0].calls_in_progress === 21, 'queried call counts by application_sid');

  result = await writeKrispUsage({
    service_provider_sid: 'zzzzz',
    account_sid: 'yyyy',
    feature: 'noise_cancellation',
    usage_seconds: 120
  });
  t.pass('wrote krisp usage for noise cancellation');

  result = await writeKrispUsage({
    service_provider_sid: 'zzzzz',
    account_sid: 'yyyy',
    feature: 'turn_taking',
    usage_seconds: 45
  });
  t.pass('wrote krisp usage for turn taking');

});
