const assert = require('assert');
const Influx = require('influx');
const AlertType = {
  WEBHOOK_STATUS_FAILURE: 'webhook-failure',
  WEBHOOK_CONNECTION_FAILURE: 'webhook-connection-failure',
  WEBHOOK_URL_NOTFOUND: 'webhook-url-notfound',
  WEBHOOK_AUTH_FAILURE: 'webhook-auth-failure',
  INVALID_APP_PAYLOAD: 'invalid-app-payload',
  TTS_NOT_PROVISIONED: 'no-tts',
  STT_NOT_PROVISIONED: 'no-stt',
  LLM_NOT_PROVISIONED: 'no-llm',
  TTS_FAILURE: 'tts-failure',
  STT_FAILURE: 'stt-failure',
  LLM_FAILURE: 'llm-failure',
  CARRIER_NOT_PROVISIONED: 'no-carrier',
  ACCOUNT_CALL_LIMIT: 'account-call-limit',
  ACCOUNT_DEVICE_LIMIT: 'account-device-limit',
  ACCOUNT_API_LIMIT: 'account-api-limit',
  SP_CALL_LIMIT: 'service-provider-call-limit',
  SP_DEVICE_LIMIT: 'service-provider-device-limit',
  SP_API_LIMIT: 'service-provider-api-limit',
  ACCOUNT_INACTIVE: 'account is inactive or suspended',
  PLAY_FILENOTFOUND: 'play-url-notfound',
  TTS_STREAMING_CONNECTION_FAILURE: 'tts-streaming-connection-failure',
  KRISP_NOT_PROVISIONED: 'no-krisp',
  /* noise isolation from a credentialed vendor (kugelaudio): no usable credential, or the
     vendor failed to start; krisp keeps KRISP_NOT_PROVISIONED */
  NOISE_ISOLATION_NOT_PROVISIONED: 'no-noise-isolation',
  NOISE_ISOLATION_FAILURE: 'noise-isolation-failure',
  APPLICATION: 'alert-from-application',
  ERROR_UPDATING_CALL: 'error-updating-call',
  WALLET_LOW_BALANCE: 'wallet-low-balance',
  WALLET_DEPLETED: 'wallet-depleted',
  WALLET_RECHARGE_FAILED: 'wallet-recharge-failed',
  /* the recording server failed POSTing a call to a call-evaluation vendor (roark, coval);
     written by upload-recordings directly via line protocol, registered here so the portal
     renders a friendly title and Node services can reference the type consistently */
  EVAL_POST_FAILURE: 'eval-post-failure',
  /* sbc-sip-sidecar: a carrier gateway failed (or errored on) an OPTIONS ping, or pinging was disabled */
  SIP_GATEWAY_OPTIONS_FAILURE: 'sip-gateway-options-failure',
  /* sbc-sip-sidecar: outbound registration failed, so registration was disabled or the carrier deactivated */
  SIP_GATEWAY_REGISTRATION_FAILURE: 'sip-gateway-registration-failure'
};

/* the reserved name of the jambonz-managed (prepaid) carrier; cdrs on this
 * trunk are dual-written to cdrs_by_end so the rating engine can sweep by
 * call END time (the cdr's own timestamp is the ATTEMPT time, so a long
 * call's cdr lands in the past and a trailing-window sweep would miss it) */
const MANAGED_TRUNK = 'jambonz';

const schemas = {
  cdrs: {
    measurement: 'cdrs',
    fields: {
      call_sid: Influx.FieldType.STRING,
      application_sid: Influx.FieldType.STRING,
      from: Influx.FieldType.STRING,
      to: Influx.FieldType.STRING,
      sip_callid: Influx.FieldType.STRING,
      sip_parent_callid: Influx.FieldType.STRING,
      sip_status: Influx.FieldType.INTEGER,
      duration: Influx.FieldType.INTEGER,
      terminated_at: Influx.FieldType.INTEGER,
      termination_reason: Influx.FieldType.STRING,
      remote_host: Influx.FieldType.STRING,
      trace_id: Influx.FieldType.STRING,
      recording_url: Influx.FieldType.STRING,
      /* written back by the rating engine (managed-carrier calls only) */
      cost: Influx.FieldType.FLOAT,
      rate: Influx.FieldType.FLOAT,
      billed_seconds: Influx.FieldType.INTEGER
    },
    tags: [
      'service_provider_sid',
      'account_sid',
      'host',
      'trunk',
      'direction',
      'answered'
    ]
  },
  cdrs_by_end: {
    measurement: 'cdrs_by_end',
    fields: {
      call_sid: Influx.FieldType.STRING,
      application_sid: Influx.FieldType.STRING,
      from: Influx.FieldType.STRING,
      to: Influx.FieldType.STRING,
      sip_callid: Influx.FieldType.STRING,
      sip_status: Influx.FieldType.INTEGER,
      duration: Influx.FieldType.INTEGER,
      attempted_at: Influx.FieldType.INTEGER,
      terminated_at: Influx.FieldType.INTEGER,
      remote_host: Influx.FieldType.STRING,
      cost: Influx.FieldType.FLOAT,
      rate: Influx.FieldType.FLOAT,
      billed_seconds: Influx.FieldType.INTEGER
    },
    tags: [
      'service_provider_sid',
      'account_sid',
      'host',
      'trunk',
      'direction',
      'answered'
    ]
  },
  /* internal profitability data: never exposed through customer-facing apis */
  call_margin: {
    measurement: 'call_margin',
    fields: {
      call_sid: Influx.FieldType.STRING,
      duration: Influx.FieldType.INTEGER,
      billed_seconds: Influx.FieldType.INTEGER,
      supplier_billed_seconds: Influx.FieldType.INTEGER,
      sell_rate: Influx.FieldType.FLOAT,
      buy_rate: Influx.FieldType.FLOAT,
      revenue: Influx.FieldType.FLOAT,
      cogs: Influx.FieldType.FLOAT,
      profit: Influx.FieldType.FLOAT
    },
    tags: [
      'service',
      'supplier',
      'service_provider_sid',
      'account_sid',
      'trunk',
      'direction',
      'category'
    ]
  },
  alerts: {
    measurement: 'alerts',
    fields: {
      message: Influx.FieldType.STRING,
      detail: Influx.FieldType.STRING,
    },
    tags: [
      'service_provider_sid',
      'account_sid',
      'alert_type',
      'vendor'
    ]
  },
  call_counts: {
    measurement: 'call_counts',
    fields: {
      calls_in_progress: Influx.FieldType.INTEGER,
    },
    tags: [
      'service_provider_sid',
      'account_sid'
    ]
  },
  sp_call_counts: {
    measurement: 'sp_call_counts',
    fields: {
      calls_in_progress: Influx.FieldType.INTEGER,
    },
    tags: [
      'service_provider_sid'
    ]
  },
  app_call_counts: {
    measurement: 'app_call_counts',
    fields: {
      calls_in_progress: Influx.FieldType.INTEGER,
    },
    tags: [
      'service_provider_sid',
      'account_sid',
      'application_sid'
    ]
  },
  system_alerts: {
    measurement: 'system_alerts',
    fields: {
      detail: Influx.FieldType.STRING,
      host: Influx.FieldType.STRING
    },
    tags: [
      'system_component',
      'state'
    ]
  },
  krisp_usage: {
    measurement: 'krisp_usage',
    fields: {
      usage_seconds: Influx.FieldType.INTEGER
    },
    tags: [
      'service_provider_sid',
      'account_sid',
      'feature'
    ]
  },
  llm_usage: {
    measurement: 'llm_usage',
    fields: {
      /* call_sid is high-cardinality — a field, not a tag (matches cdrs) */
      call_sid: Influx.FieldType.STRING,
      /* per-call turn index; (call_sid, supplier_sid, turn) identifies a point
       * so the rating engine debits each turn exactly once */
      turn: Influx.FieldType.INTEGER,
      input_tokens: Influx.FieldType.INTEGER,
      output_tokens: Influx.FieldType.INTEGER
    },
    tags: [
      'service_provider_sid',
      'account_sid',
      'supplier_sid'
    ]
  }
};

/* How many points per database are kept for the next flush after failed
 * writes (opts.maxRetryPoints); beyond that the oldest are dropped. */
const MAX_RETRY_POINTS = 10000;

/* How the influx client reports that influxdb could not take the points right
 * now: a ServiceNotAvailableError for a 5xx, a timeout or no available host (the
 * class is not exported, hence the name check), or the code of a network error. */
const RETRYABLE_CODES = ['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'ESOCKETTIMEDOUT', 'EHOSTUNREACH',
  'ENETUNREACH', 'ENOTFOUND', 'EAI_AGAIN', 'EPIPE'];
const isRetryable = (err) => !!err &&
  ((err.constructor && 'ServiceNotAvailableError' === err.constructor.name) || RETRYABLE_CODES.includes(err.code));

/* Points that a failed write never keeps for the next flush: those of
 * writeRatedCdrs.  The rating sweep charges a call once writeRatedCdrs resolves,
 * and a call whose cost is stored counts as rated (see queryRatingCandidates).
 * A cost stored by a later flush, after the call was rejected, could leave the
 * call rated but not charged; dropped, the call can be rated again by the next
 * sweep. */
const noRetry = new WeakSet();

/* After a failed write, keep the points that can be written again on the next
 * flush: only when influxdb could not take them (a 4xx would fail again), and
 * only points with their own timestamp, which a repeat overwrites; a point
 * without one would be stored at the time of the late write.  Kept points do
 * not count towards commitSize, so an outage does not turn every write call
 * into a write attempt. */
const keepForRetry = (client, batch, err) => {
  const {locals} = client;
  const keep = isRetryable(err) ?
    batch.filter((point) => undefined !== point.timestamp && !noRetry.has(point)) : [];
  locals.retry = keep.slice(-locals.maxRetryPoints);
  locals.logger.error({err}, `time-series: failed to write ${batch.length} point(s) to ${locals.db}; ` +
    `kept ${locals.retry.length} for the next flush, dropped ${batch.length - locals.retry.length}`);
};

/* Write a batch taken out of the buffer.  If that fails, keep what can be
 * written again on the next flush, and reject. */
const writeBatch = async(client, batch) => {
  const {locals} = client;
  try {
    if (!locals.initialized) await initDatabase(client, locals.db);
    await client.writePoints(batch);
  } catch (err) {
    keepForRetry(client, batch, err);
    throw err;
  }
};

/* The write in flight failed because influxdb is unavailable, so the write queued
 * behind it is not tried: the influx client would refuse it ("No host available"
 * while it backs off from its host) or it would fail the same way.  The buffered
 * points stay for the next flush, as after any failed write, except those of
 * writeRatedCdrs (see noRetry), and the queued callers get that error. */
const deferQueued = (client, err) => {
  const {locals} = client;
  const buffered = locals.data.length;
  locals.data = locals.data.filter((point) => !noRetry.has(point));
  const dropped = buffered - locals.data.length;
  if (dropped) {
    locals.logger.error({err}, `time-series: dropped ${dropped} point(s) of writeRatedCdrs queued for ${locals.db} ` +
      'behind a failed write');
  }
  throw err;
};

/* Write the buffered points, one write at a time per database.  A write asked
 * for while another is in flight waits for that one, then takes every point
 * buffered by then.  A caller waits for the write that holds its points: it
 * resolves once that write succeeds, and is rejected if it fails or is not
 * tried (see deferQueued). */
const writeData = (client) => {
  const {locals} = client;
  if (locals.queued) return locals.queued;
  if (0 === locals.data.length && 0 === locals.retry.length) return Promise.resolve();
  if (locals.writing) {
    locals.queued = locals.writing.then(() => null, (err) => err).then((err) => {
      locals.queued = null;
      return isRetryable(err) ? deferQueued(client, err) : writeData(client);
    });
    return locals.queued;
  }
  /* take the points out of the buffer before writing them, so that points
   * queued while the write is in flight are not cleared along with them */
  const batch = [...locals.retry, ...locals.data];
  locals.retry = [];
  locals.data = [];
  locals.writing = writeBatch(client, batch).finally(() => {
    locals.writing = null;
  });
  return locals.writing;
};

/* for application */
const createCallCountsQueryApp = ({page, page_size, days, start, end}) => {
  let sql = 'SELECT * from app_call_counts WHERE application_sid = $application_sid ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  sql += ' ORDER BY time DESC';
  if (page_size) sql += ' LIMIT $page_size';
  if (page) sql += ' OFFSET $offset';
  return sql;
};

const createCallCountsCountQueryApp = ({days, start, end}) => {
  let sql = 'SELECT COUNT(calls_in_progress) from app_call_counts WHERE application_sid = $application_sid ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  return sql;
};

/* for Service Provider */
const createCallCountsQuerySP = ({page, page_size, days, start, end}) => {
  let sql = 'SELECT * from sp_call_counts WHERE service_provider_sid = $service_provider_sid ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  sql += ' ORDER BY time DESC';
  if (page_size) sql += ' LIMIT $page_size';
  if (page) sql += ' OFFSET $offset';
  return sql;
};

const createCallCountsCountQuerySP = ({days, start, end}) => {
  let sql = 'SELECT COUNT(calls_in_progress) from sp_call_counts WHERE service_provider_sid = $service_provider_sid ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  return sql;
};

/* for Account */
const createCallCountsQuery = ({page, page_size, days, start, end}) => {
  let sql = 'SELECT * from call_counts WHERE account_sid = $account_sid ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  sql += ' ORDER BY time DESC';
  if (page_size) sql += ' LIMIT $page_size';
  if (page) sql += ' OFFSET $offset';
  return sql;
};

const createCallCountsCountQuery = ({days, start, end}) => {
  let sql = 'SELECT COUNT(calls_in_progress) from call_counts WHERE account_sid = $account_sid ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  return sql;
};

/* A regex cannot be a bound parameter on every influxdb 1.x, so the filter is
 * part of the statement.  Everything but letters and digits is written as a hex
 * escape, so that the filter matches as plain text (e.g. "+1 (508)"). */
const createCdrFilter = (filter) => {
  const text = String(filter).replace(/[^A-Za-z0-9]/gu, (c) => `\\x{${c.codePointAt(0).toString(16)}}`);
  return `AND ("from" =~ /${text}/ OR "to" =~ /${text}/ OR call_sid = $filter) `;
};

/* for Service Provider */
const createCdrQuerySP = ({
  page, page_size, trunk, direction, answered, filter,
  sip_callid, trace_id, days, start, end
}) => {
  let sql = 'SELECT * from cdrs WHERE service_provider_sid = $service_provider_sid ';
  if (trunk) sql += 'AND trunk = $trunk ';
  if (direction) sql += 'AND direction = $direction ';
  if (['true', 'false'].includes(answered)) sql += 'AND answered = $answered ';
  if (filter) sql += createCdrFilter(filter);
  if (sip_callid) sql += 'AND sip_callid = $sip_callid ';
  if (trace_id) sql += 'AND trace_id = $trace_id ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  sql += ' ORDER BY time DESC';
  if (page_size) sql += ' LIMIT $page_size';
  if (page) sql += ' OFFSET $offset';
  return sql;
};
const createCdrCountQuerySP = ({trunk, direction, answered, filter, sip_callid, trace_id, days, start, end}) => {
  let sql = 'SELECT COUNT(sip_callid) from cdrs WHERE service_provider_sid = $service_provider_sid ';
  if (trunk) sql += 'AND trunk = $trunk ';
  if (direction) sql += 'AND direction = $direction ';
  if (['true', 'false'].includes(answered)) sql += 'AND answered = $answered ';
  if (filter) sql += createCdrFilter(filter);
  if (sip_callid) sql += 'AND sip_callid = $sip_callid ';
  if (trace_id) sql += 'AND trace_id = $trace_id ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  return sql;
};

/* for Account */
const createCdrQuery = ({
  page, page_size, trunk, direction, answered, filter,
  sip_callid, trace_id, days, start, end
}) => {
  let sql = 'SELECT * from cdrs WHERE account_sid = $account_sid ';
  if (trunk) sql += 'AND trunk = $trunk ';
  if (direction) sql += 'AND direction = $direction ';
  if (['true', 'false'].includes(answered)) sql += 'AND answered = $answered ';
  if (filter) sql += createCdrFilter(filter);
  if (sip_callid) sql += 'AND sip_callid = $sip_callid ';
  if (trace_id) sql += 'AND trace_id = $trace_id ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  sql += ' ORDER BY time DESC';
  if (page_size) sql += ' LIMIT $page_size';
  if (page) sql += ' OFFSET $offset';
  return sql;
};
const createCdrCountQuery = ({trunk, direction, answered, filter, sip_callid, trace_id, days, start, end}) => {
  let sql = 'SELECT COUNT(sip_callid) from cdrs WHERE account_sid = $account_sid ';
  if (trunk) sql += 'AND trunk = $trunk ';
  if (direction) sql += 'AND direction = $direction ';
  if (['true', 'false'].includes(answered)) sql += 'AND answered = $answered ';
  if (filter) sql += createCdrFilter(filter);
  if (sip_callid) sql += 'AND sip_callid = $sip_callid ';
  if (trace_id) sql += 'AND trace_id = $trace_id ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  return sql;
};

/* for Service Provider */
const createAlertsQuerySP = ({target_sid, alert_type, page, page_size, days, start, end}) => {
  // eslint-disable-next-line max-len
  let sql = 'SELECT * FROM alerts WHERE service_provider_sid = $service_provider_sid ';
  if (target_sid) sql += 'AND target_sid = $target_sid ';
  if (alert_type) sql += 'AND alert_type = $alert_type ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  sql += ' ORDER BY time DESC';
  if (page_size) sql += ' LIMIT $page_size';
  if (page) sql += ' OFFSET $offset';
  return sql;
};

const createAlertsCountQuerySP = ({target_sid, alert_type, days, start, end}) => {
  let sql = 'SELECT COUNT(message) FROM alerts WHERE service_provider_sid = $service_provider_sid ';
  if (target_sid) sql += 'AND target_sid = $target_sid ';
  if (alert_type) sql += 'AND alert_type = $alert_type ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  return sql;
};

/* for Account */
const createAlertsQuery = ({target_sid, alert_type, page, page_size, days, start, end}) => {
  let sql = 'SELECT * FROM alerts WHERE account_sid = $account_sid ';
  if (target_sid) sql += 'AND target_sid = $target_sid ';
  if (alert_type) sql += 'AND alert_type = $alert_type ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  sql += ' ORDER BY time DESC';
  if (page_size) sql += ' LIMIT $page_size';
  if (page) sql += ' OFFSET $offset';
  return sql;
};

const createAlertsCountQuery = ({target_sid, alert_type, days, start, end}) => {
  let sql = 'SELECT COUNT(message) FROM alerts WHERE account_sid = $account_sid ';
  if (target_sid) sql += 'AND target_sid = $target_sid ';
  if (alert_type) sql += 'AND alert_type = $alert_type ';
  if (days) sql += 'AND time > $timestamp ';
  else {
    if (start) sql += 'AND time >= $start ';
    if (end) sql += 'AND time <= $end ';
  }
  return sql;
};

const initDatabase = async(client, dbName) => {
  const names = await client.getDatabaseNames();
  if (!names.includes(dbName)) {
    await client.createDatabase(dbName);
  }
  client.locals.initialized = true;
};

/* queryRaw resolves even when a statement failed: influxdb 1.x answers 200 with
 * an error on that statement's result (query-timeout, max-select-point,
 * max-select-series, a killed query).  Throw, so a failed query is not read as
 * an empty result. */
const queryRaw = async(client, sql, opts) => {
  const res = await client.queryRaw(sql, opts);
  const failed = (res.results || []).find((r) => r.error);
  if (failed) throw new Error(`influxdb query failed: ${failed.error}`);
  return res;
};

const writeCallCount = async(client, count) => {
  if (!client.locals.initialized) await initDatabase(client, 'call_counts');
  const {service_provider_sid, account_sid, ...fields} = count;
  const data = {
    measurement: 'call_counts',
    fields,
    tags: {
      service_provider_sid,
      account_sid
    }
  };
  client.locals.data = [...client.locals.data, ...[data]];
  if (client.locals.data.length >= client.locals.commitSize) {
    await writeData(client);
  }
  return;
};

const writeCallCountSP = async(client, count) => {
  if (!client.locals.initialized) await initDatabase(client, 'sp_call_counts');
  const {service_provider_sid, ...fields} = count;
  const data = {
    measurement: 'sp_call_counts',
    fields,
    tags: {
      service_provider_sid
    }
  };
  client.locals.data = [...client.locals.data, ...[data]];
  if (client.locals.data.length >= client.locals.commitSize) {
    await writeData(client);
  }
  return;
};

const writeCallCountApp = async(client, count) => {
  if (!client.locals.initialized) await initDatabase(client, 'app_call_counts');
  const {application_sid, service_provider_sid, account_sid, ...fields} = count;
  const data = {
    measurement: 'app_call_counts',
    fields,
    tags: {
      service_provider_sid,
      account_sid,
      application_sid
    }
  };
  client.locals.data = [...client.locals.data, ...[data]];
  if (client.locals.data.length >= client.locals.commitSize) {
    await writeData(client);
  }
  return;
};

const queryCallCountsApp = async(client, opts) => {
  if (!client.locals.initialized) await initDatabase(client, 'app_call_counts');
  const response = {
    total: 0,
    page_size: opts.page_size,
    page: opts.page,
    data: []
  };
  const params = generateBindParameters(opts);
  const sqlTotal = createCallCountsCountQueryApp(opts);
  const obj = await queryRaw(client, sqlTotal, { placeholders: params});
  //console.log(`sqlTotal: ${sqlTotal}, results: ${JSON.stringify(obj)}`);
  if (!obj.results || !obj.results[0].series) return response;
  response.total = obj.results[0].series[0].values[0][1];

  const sql = createCallCountsQueryApp(opts);
  const res = await queryRaw(client, sql, { placeholders: params});
  //console.log(`sql: ${sqlTotal}, results: ${JSON.stringify(res)}`);
  if (res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    const data = values.map((v) => {
      const obj = {};
      v.forEach((val, idx) => {
        v.forEach((val, idx) => {
          const key = columns[idx];
          obj[key] = val;
        });
      });
      return obj;
    });
    response.data = data;
  }
  return response;
};

const queryCallCountsSP = async(client, opts) => {
  if (!client.locals.initialized) await initDatabase(client, 'sp_call_counts');
  const response = {
    total: 0,
    page_size: opts.page_size,
    page: opts.page,
    data: []
  };
  const params = generateBindParameters(opts);
  const sqlTotal = createCallCountsCountQuerySP(opts);
  const obj = await queryRaw(client, sqlTotal, { placeholders: params});
  //console.log(`sqlTotal: ${sqlTotal}, results: ${JSON.stringify(obj)}`);
  if (!obj.results || !obj.results[0].series) return response;
  response.total = obj.results[0].series[0].values[0][1];

  const sql = createCallCountsQuerySP(opts);
  const res = await queryRaw(client, sql, { placeholders: params});
  //console.log(`sql: ${sqlTotal}, results: ${JSON.stringify(res)}`);
  if (res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    const data = values.map((v) => {
      const obj = {};
      v.forEach((val, idx) => {
        v.forEach((val, idx) => {
          const key = columns[idx];
          obj[key] = val;
        });
      });
      return obj;
    });
    response.data = data;
  }
  return response;
};

const queryCallCounts = async(client, opts) => {
  if (!client.locals.initialized) await initDatabase(client, 'call_counts');
  const response = {
    total: 0,
    page_size: opts.page_size,
    page: opts.page,
    data: []
  };
  const params = generateBindParameters(opts);
  const sqlTotal = createCallCountsCountQuery(opts);
  const obj = await queryRaw(client, sqlTotal, { placeholders: params});
  //console.log(`sqlTotal: ${sqlTotal}, results: ${JSON.stringify(obj)}`);
  if (!obj.results || !obj.results[0].series) return response;
  response.total = obj.results[0].series[0].values[0][1];

  const sql = createCallCountsQuery(opts);
  const res = await queryRaw(client, sql, { placeholders: params});
  //console.log(`sql: ${sqlTotal}, results: ${JSON.stringify(res)}`);
  if (res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    const data = values.map((v) => {
      const obj = {};
      v.forEach((val, idx) => {
        v.forEach((val, idx) => {
          const key = columns[idx];
          obj[key] = val;
        });
      });
      return obj;
    });
    response.data = data;
  }
  return response;
};

const writeCdrs = async(client, cdrs) => {
  if (!client.locals.initialized) await initDatabase(client, 'cdrs');
  const points = [];
  (Array.isArray(cdrs) ? cdrs : [cdrs])
    .forEach((cdr) => {
      const {direction, host, trunk, service_provider_sid, account_sid, answered, attempted_at, ...fields} = cdr;
      const tags = {
        direction,
        host,
        trunk,
        service_provider_sid,
        account_sid,
        answered
      };
      points.push({
        measurement: 'cdrs',
        timestamp: nsTimestamp(attempted_at, fields.call_sid),
        fields,
        tags
      });
      /* managed-carrier cdrs are also indexed by call END time for the
       * near-real-time rating sweep */
      if (MANAGED_TRUNK === trunk && fields.terminated_at) {
        points.push({
          measurement: 'cdrs_by_end',
          timestamp: nsTimestamp(fields.terminated_at, fields.call_sid),
          fields: {...fields, attempted_at: new Date(attempted_at).getTime()},
          tags
        });
      }
    });
  //console.log(`writing cdrs: ${JSON.stringify(points)}`);
  client.locals.data = [...client.locals.data, ...points];
  if (client.locals.data.length >= client.locals.commitSize) {
    await writeData(client);
  }
  return;
};

/* ---- rating engine support ----
 * The rating daemon sweeps cdrs_by_end (indexed by call END time), prices
 * each call, and writes the results back: customer-facing cost fields merge
 * onto the original cdrs/cdrs_by_end points (same series + timestamp), and
 * internal profitability lands in call_margin.  All timestamps are handled
 * at millisecond precision, which round-trips exactly because every point
 * is written from a Date. */

const CDR_TAGS = ['service_provider_sid', 'account_sid', 'host', 'trunk', 'direction', 'answered'];

/* Two calls with identical tag sets ending (or starting) in the same
 * millisecond would collide onto one influx point (same series + timestamp,
 * last write wins) — silently losing a billable cdr.  Spread each call into
 * the unused sub-millisecond nanosecond space with a deterministic hash of
 * its call_sid: unique enough to avoid collisions, reproducible so the
 * rating write-back merges onto the same point. */
const subMsOffset = (call_sid) => {
  let h = 2166136261;
  const str = String(call_sid || '');
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return (h >>> 0) % 1000000;
};
const nsTimestamp = (ms, call_sid) =>
  `${Math.trunc(new Date(ms).getTime())}${String(subMsOffset(call_sid)).padStart(6, '0')}`;

/** managed-carrier calls that ENDED in (start, end]; rows carry end_time,
 *  attempted_at (ms) and the full tag set needed for write-back.  Rows that
 *  already carry a cost field have been rated. */
const queryRatingCandidates = async(client, {trunk, start, end, limit = 5000, offset = 0}) => {
  if (!client.locals.initialized) await initDatabase(client, 'cdrs');
  /* bare integer time literals are NANOSECONDS in influxql; suffix our
   * millisecond bounds explicitly */
  const startMs = Math.trunc(new Date(start).getTime());
  const endMs = Math.trunc(new Date(end).getTime());
  const sql = `SELECT * FROM cdrs_by_end WHERE trunk = $trunk
    AND time > ${startMs}ms AND time <= ${endMs}ms ORDER BY time ASC LIMIT $limit OFFSET $offset`;
  const res = await queryRaw(client, sql, {
    placeholders: {trunk, limit, offset},
    precision: 'ms',
  });
  if (!res.results || !res.results[0].series) return [];
  const {columns, values} = res.results[0].series[0];
  return values.map((v) => {
    const obj = {};
    v.forEach((val, idx) => {
      obj['time' === columns[idx] ? 'end_time' : columns[idx]] = val;
    });
    return obj;
  });
};

/** merge rated fields onto the original cdr point and its by-end twin */
const writeRatedCdrs = async(client, rows) => {
  if (!client.locals.initialized) await initDatabase(client, 'cdrs');
  const points = [];
  for (const row of rows) {
    const fields = {cost: row.cost, rate: row.rate, billed_seconds: row.billed_seconds};
    const tags = {};
    for (const t of CDR_TAGS) tags[t] = row.tags[t];
    points.push({measurement: 'cdrs',
      timestamp: nsTimestamp(row.attempted_at, row.call_sid), fields, tags});
    points.push({measurement: 'cdrs_by_end',
      timestamp: nsTimestamp(row.end_time, row.call_sid), fields, tags});
  }
  /* if their write fails, the next sweep rates these calls again (see noRetry) */
  points.forEach((point) => noRetry.add(point));
  client.locals.data = [...client.locals.data, ...points];
  await writeData(client);
};

/** internal profitability points; never surfaced through customer apis */
const writeCallMargin = async(client, rows) => {
  if (!client.locals.initialized) await initDatabase(client, 'cdrs');
  const points = rows.map((row) => ({
    measurement: 'call_margin',
    timestamp: nsTimestamp(row.attempted_at, row.call_sid),
    fields: {
      call_sid: row.call_sid,
      duration: row.duration,
      billed_seconds: row.billed_seconds,
      supplier_billed_seconds: row.supplier_billed_seconds,
      sell_rate: row.sell_rate,
      buy_rate: row.buy_rate,
      revenue: row.revenue,
      cogs: row.cogs,
      profit: row.profit,
    },
    tags: {
      service: row.service || 'voice',
      supplier: row.supplier,
      service_provider_sid: row.service_provider_sid,
      account_sid: row.account_sid,
      trunk: row.trunk,
      direction: row.direction,
      category: row.category,
    },
  }));
  client.locals.data = [...client.locals.data, ...points];
  await writeData(client);
};

/** per-account usage totals for the nightly ledger posting, attributed by
 *  call END time so every rated call lands in exactly one posting day */
const queryDailyUsageTotals = async(client, {trunk, start, end}) => {
  if (!client.locals.initialized) await initDatabase(client, 'cdrs');
  const startMs = Math.trunc(new Date(start).getTime());
  const endMs = Math.trunc(new Date(end).getTime());
  const sql = `SELECT SUM(cost) AS total_cost, SUM(billed_seconds) AS total_billed_seconds,
    COUNT(cost) AS calls FROM cdrs_by_end WHERE trunk = $trunk
    AND time > ${startMs}ms AND time <= ${endMs}ms GROUP BY account_sid`;
  const res = await queryRaw(client, sql, {
    placeholders: {trunk},
    precision: 'ms',
  });
  if (!res.results || !res.results[0].series) return [];
  return res.results[0].series.map((s) => {
    const obj = {account_sid: s.tags.account_sid};
    s.values[0].forEach((val, idx) => {
      if ('time' !== s.columns[idx]) obj[s.columns[idx]] = val;
    });
    return obj;
  });
};

const writeSystemAlerts = async(client, systemAlerts) => {
  if (!client.locals.initialized) await initDatabase(client, 'system_alerts');
  systemAlerts = (Array.isArray(systemAlerts) ? systemAlerts : [systemAlerts])
    .map((systemAlert) => {
      const {system_component, state, fields} = systemAlert;
      return {
        measurement: 'system_alerts',
        timestamp: new Date(),
        fields,
        tags: {
          system_component,
          state
        }
      };
    });
  client.locals.data = [...client.locals.data, ...systemAlerts];
  await writeData(client);
  return;
};

const writeKrispUsage = async(client, usage) => {
  if (!client.locals.initialized) await initDatabase(client, 'krisp_usage');
  const {service_provider_sid, account_sid, feature, ...fields} = usage;
  const data = {
    measurement: 'krisp_usage',
    timestamp: new Date(),
    fields,
    tags: {
      service_provider_sid,
      account_sid,
      feature
    }
  };
  client.locals.data = [...client.locals.data, ...[data]];
  if (client.locals.data.length >= client.locals.commitSize) {
    await writeData(client);
  }
};

const writeLlmUsage = async(client, usage) => {
  if (!client.locals.initialized) await initDatabase(client, 'llm_usage');
  /* tags are the low-cardinality dimensions; call_sid/turn/tokens are fields */
  const {service_provider_sid, account_sid, supplier_sid, ...fields} = usage;
  const data = {
    measurement: 'llm_usage',
    timestamp: new Date(),
    fields,
    tags: {
      service_provider_sid,
      account_sid,
      supplier_sid
    }
  };
  client.locals.data = [...client.locals.data, ...[data]];
  if (client.locals.data.length >= client.locals.commitSize) {
    await writeData(client);
  }
};

/**
 * Read llm_usage points in a time window for the rating engine's sweep.
 * One point per (call_sid, supplier_sid).  Re-reads are safe: the caller
 * debits with an idempotency_key derived from call_sid+supplier_sid, so a
 * point rated twice is a ledger no-op.  Returns raw token counts; the
 * caller applies the supplier's per-1k input/output rates.
 */
const queryLlmUsage = async(client, {startISO, endISO}) => {
  if (!client.locals.initialized) await initDatabase(client, 'llm_usage');
  const sql = 'SELECT input_tokens, output_tokens, turn, call_sid, ' +
    'service_provider_sid, account_sid, supplier_sid FROM llm_usage ' +
    'WHERE time >= $start AND time < $end';
  const res = await queryRaw(client, sql, {placeholders: {start: startISO, end: endISO}});
  const out = [];
  if (res.results && res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    for (const v of values) {
      const obj = {};
      v.forEach((val, idx) => {
        obj['time' === columns[idx] ? 'time' : columns[idx]] = val;
      });
      out.push(obj);
    }
  }
  return out;
};

const queryCdrsSP = async(client, opts) => {
  if (!client.locals.initialized) await initDatabase(client, 'cdrs');
  const response = {
    total: 0,
    page_size: opts.page_size,
    page: opts.page,
    data: []
  };
  const params = generateBindParameters(opts);
  const sqlTotal = createCdrCountQuerySP(opts);
  const obj = await queryRaw(client, sqlTotal, { placeholders: params});
  //console.log(`sql: ${sqlTotal}, results: ${JSON.stringify(obj)}`);
  if (!obj.results || !obj.results[0].series) return response;
  response.total = obj.results[0].series[0].values[0][1];

  const sql = createCdrQuerySP(opts);
  const res = await queryRaw(client, sql, { placeholders: params});
  if (res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    const data = values.map((v) => {
      const obj = {};
      v.forEach((val, idx) => {
        const key = 'time' === columns[idx] ? 'attempted_at' : columns[idx];
        let retvalue = val;
        if (['answered_at', 'terminated_at'].includes(key)) retvalue = new Date(val);
        if (key === 'answered') retvalue = 'true' === val ? true : false;
        obj[key] = retvalue;
      });
      return obj;
    });
    response.data = data;
  }
  return response;
};

const queryCdrs = async(client, opts) => {
  if (!client.locals.initialized) await initDatabase(client, 'cdrs');
  const response = {
    total: 0,
    page_size: opts.page_size,
    page: opts.page,
    data: []
  };
  const params = generateBindParameters(opts);
  const sqlTotal = createCdrCountQuery(opts);
  const obj = await queryRaw(client, sqlTotal, { placeholders: params});
  //console.log(`sql: ${sqlTotal}, results: ${JSON.stringify(obj)}`);
  if (!obj.results || !obj.results[0].series) return response;
  response.total = obj.results[0].series[0].values[0][1];

  const sql = createCdrQuery(opts);
  const res = await queryRaw(client, sql, { placeholders: params});
  //console.log(JSON.stringify(res.results[0]));
  if (res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    const data = values.map((v) => {
      const obj = {};
      v.forEach((val, idx) => {
        const key = 'time' === columns[idx] ? 'attempted_at' : columns[idx];
        let retvalue = val;
        if (['answered_at', 'terminated_at'].includes(key)) retvalue = new Date(val);
        if (key === 'answered') retvalue = 'true' === val ? true : false;
        obj[key] = retvalue;
      });
      return obj;
    });
    response.data = data;
  }
  return response;
};

/* Alerts are buffered and flushed in batches, so an alert without its own time
 * would be stored at flush time (out of order with whatever happened in
 * between) and, after a failed flush, could not be kept for retry (see
 * keepForRetry).  Stamp each one when it is written: the caller's Date if it
 * gave one, otherwise now.  A sequence number fills the sub-millisecond digits
 * so that alerts in the same series and millisecond do not overwrite each
 * other.  A timestamp that is not a Date (already in the write precision) is
 * left as it is. */
let alertSeq = 0;
const alertTimestamp = (timestamp) => {
  if (undefined !== timestamp && !(timestamp instanceof Date)) return timestamp;
  const ms = timestamp ? timestamp.getTime() : Date.now();
  alertSeq = (alertSeq + 1) % 1000000;
  return `${Math.trunc(ms)}${String(alertSeq).padStart(6, '0')}`;
};

const writeAlerts = async(client, alerts) => {
  if (!client.locals.initialized) await initDatabase(client, 'alerts');
  alerts = (Array.isArray(alerts) ? alerts : [alerts])
    .map((alert) => {
      const {
        alert_type,
        service_provider_sid,
        account_sid,
        target_sid,
        url,
        status,
        vendor,
        label,
        count,
        detail,
        timestamp
      } = alert;
      let message = alert.message;
      if (!message) {
        switch (alert_type) {
          case AlertType.WEBHOOK_STATUS_FAILURE:
            message = `${url} returned ${status}`;
            break;
          case AlertType.WEBHOOK_CONNECTION_FAILURE:
            message = `failed to connect to ${url}`;
            break;
          case AlertType.WEBHOOK_AUTH_FAILURE:
            message = `authentication failure: ${url}`;
            break;
          case AlertType.WEBHOOK_URL_NOTFOUND:
            message = `webhook url not found: ${url}`;
            break;
          case AlertType.INVALID_APP_PAYLOAD:
            message = `${url} return invalid app payload`;
            break;
          case AlertType.TTS_NOT_PROVISIONED: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            message = `text to speech credentials for ${v} have not been provisioned`;
            break;
          }
          case AlertType.STT_NOT_PROVISIONED: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            message = `speech to text credentials for ${v} have not been provisioned`;
            break;
          }
          case AlertType.TTS_FAILURE: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            message = `text to speech request to ${v} failed${detail ? `: ${detail}` : ''}`;
            break;
          }
          case AlertType.STT_FAILURE: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            message = `speech to text request to ${v} failed${detail ? `: ${detail}` : ''}`;
            break;
          }
          case AlertType.LLM_NOT_PROVISIONED: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            message = `large language model credentials for ${v} have not been provisioned`;
            break;
          }
          case AlertType.LLM_FAILURE: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            // Include the vendor's own error text (passed via `detail`) rather
            // than the misleading "check your credentials" phrasing — most
            // LLM failures are not credential issues (model not in region,
            // rate limit, transient vendor 500, etc.).
            message = `large language model request to ${v} failed${detail ? `: ${detail}` : ''}`;
            break;
          }
          case AlertType.NOISE_ISOLATION_NOT_PROVISIONED: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            message = `noise isolation credentials for ${v} have not been provisioned`;
            break;
          }
          case AlertType.NOISE_ISOLATION_FAILURE: {
            const v = label ? `${vendor} (label: ${label})` : vendor;
            message = `noise isolation with ${v} failed to start${detail ? `: ${detail}` : ''}`;
            break;
          }
          case AlertType.CARRIER_NOT_PROVISIONED:
            message = 'outbound call failure: no carriers have been provisioned';
            break;
          case AlertType.ACCOUNT_CALL_LIMIT:
            message = `you have exceeded your account call limit of ${count}; please consider upgrading your plan`;
            break;
          case AlertType.ACCOUNT_DEVICE_LIMIT:
            message =
              // eslint-disable-next-line max-len
              `you have exceeded your account limit of ${count} registered devices; please consider upgrading your plan`;
            break;
          case AlertType.ACCOUNT_API_LIMIT:
            message = `you have exceeded your account api limit of ${count}; please consider upgrading your plan`;
            break;
          case AlertType.SP_CALL_LIMIT:
            // eslint-disable-next-line max-len
            message = `you have exceeded your service provider call limit of ${count}; please consider upgrading your plan`;
            break;
          case AlertType.SP_DEVICE_LIMIT:
            message =
              // eslint-disable-next-line max-len
              `you have exceeded your service provider limit of ${count} registered devices; please consider upgrading your plan`;
            break;
          case AlertType.SP_API_LIMIT:
            // eslint-disable-next-line max-len
            message = `you have exceeded your service provider api limit of ${count}; please consider upgrading your plan`;
            break;
          case AlertType.PLAY_FILENOTFOUND:
            message = `The file at ${url} was not found`;
            break;
          case AlertType.TTS_STREAMING_CONNECTION_FAILURE:
            message = `Failed to connect to tts streaming service at ${vendor}`;
            break;
          case AlertType.ERROR_UPDATING_CALL:
            message = `error updating call${detail ? `: ${detail}` : ''}`;
            break;
          case AlertType.WALLET_LOW_BALANCE:
            // eslint-disable-next-line max-len
            message = `your prepaid wallet balance has fallen below $${count}; add funds to avoid service interruption`;
            break;
          case AlertType.WALLET_DEPLETED:
            // eslint-disable-next-line max-len
            message = 'your prepaid wallet is out of funds; calls using jambonz carrier services are paused until you add funds';
            break;
          case AlertType.WALLET_RECHARGE_FAILED:
            // eslint-disable-next-line max-len
            message = `automatic wallet recharge failed${detail ? `: ${detail}` : ''}; please add funds or update your payment method`;
            break;
          case AlertType.EVAL_POST_FAILURE:
            // eslint-disable-next-line max-len
            message = `failed sending call data to ${vendor || 'the call-evaluation service'} for evaluation${detail ? `: ${detail}` : ''}`;
            break;
          default:
            break;
        }
      }
      /* Never write an undefined/empty (or non-string) message field. In line
       * protocol an undefined value serializes to the bare token `undefined`,
       * which InfluxDB rejects ("invalid boolean") and fails the entire batch
       * write — taking down every alert in the same flush. */
      if (!message) message = alert_type || 'unknown alert';
      let fields =  { message: String(message) };
      if (target_sid) fields = Object.assign(fields, {target_sid});
      /* omit absent scope tags rather than writing the literal string
       * "undefined" (an alert without an account, e.g. an org-level wallet
       * alert, would otherwise carry account_sid="undefined") */
      const obj = {measurement: 'alerts', fields: fields, tags: { alert_type,
        ...(service_provider_sid && {service_provider_sid}),
        ...(account_sid && {account_sid}),
        ...(vendor && {vendor})}};
      obj.timestamp = alertTimestamp(timestamp || undefined);
      if (detail) obj.fields.detail = detail;
      return obj;
    });
  //console.log(`writing alerts: ${JSON.stringify(alerts)}`);
  client.locals.data = [...client.locals.data, ...alerts];
  if (client.locals.data.length >= client.locals.commitSize) {
    await writeData(client);
  }
  return;
};

const generateBindParameters = (opts) => {
  const params = {...opts};
  if (opts.days) params.timestamp = Date.now() * 1000000 - opts.days * 24 * 60 * 60 * 1000000000;
  if (opts.page) params.offset = opts.page  - 1 >= 0 && opts.page_size >= 0 ? (opts.page  - 1) * opts.page_size : 0;
  if (opts.page_size) params.page_size = parseInt(opts.page_size);
  return params;
};

const queryAlertsSP = async(client, opts) => {
  if (!client.locals.initialized) await initDatabase(client, 'alerts');
  const response = {
    total: 0,
    page_size: opts.page_size,
    page: opts.page,
    data: []
  };
  const params = generateBindParameters(opts);
  const sqlTotal = createAlertsCountQuerySP(opts);
  const obj = await queryRaw(client, sqlTotal, { placeholders: params});
  //console.log(`query total alerts: ${sqlTotal}: ${JSON.stringify(obj)}`);
  if (!obj.results || !obj.results[0].series) return response;
  response.total = obj.results[0].series[0].values[0][1];

  const sql = createAlertsQuerySP(opts);
  const res = await queryRaw(client, sql, { placeholders: params});
  if (res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    const data = values.map((v) => {
      const obj = {};
      v.forEach((val, idx) => {
        const key = columns[idx];
        obj[key] = val;
      });
      return obj;
    });
    response.data = data;
  }
  return response;
};

const queryAlerts = async(client, opts) => {
  if (!client.locals.initialized) await initDatabase(client, 'alerts');
  const response = {
    total: 0,
    page_size: opts.page_size,
    page: opts.page,
    data: []
  };
  const params = generateBindParameters(opts);
  const sqlTotal = createAlertsCountQuery(opts);
  const obj = await queryRaw(client, sqlTotal, { placeholders: params});
  //console.log(`query total alerts: ${sqlTotal}: ${JSON.stringify(obj)}`);
  if (!obj.results || !obj.results[0].series) return response;
  response.total = obj.results[0].series[0].values[0][1];

  const sql = createAlertsQuery(opts);
  const res = await queryRaw(client, sql, { placeholders: params});
  if (res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    const data = values.map((v) => {
      const obj = {};
      v.forEach((val, idx) => {
        const key = columns[idx];
        obj[key] = val;
      });
      return obj;
    });
    response.data = data;
  }
  return response;
};

/* poll helper: all account-scoped alerts whose point time is in the half-open
 * nanosecond window (sinceNs, untilNs], oldest first. Used by the api-server to
 * centrally deliver alerts to account alert hooks. sinceNs/untilNs are
 * nanosecond-epoch integer strings the caller generates (a monotonic wall-clock
 * high-water), injected as bare integer literals — InfluxQL reads a bare integer
 * in a time predicate as nanoseconds, and keeping them as strings avoids JS
 * number-precision loss at ns magnitude. Only points carrying an account_sid tag
 * are returned (org/SP-only alerts are skipped). */
const nsLiteral = (v) => String(v).replace(/[^0-9]/g, '');

const createAlertsSinceQuery = ({sinceNs, untilNs, limit}) => {
  let sql = `SELECT * FROM alerts WHERE account_sid != '' AND time > ${nsLiteral(sinceNs)}`;
  if (untilNs) sql += ` AND time <= ${nsLiteral(untilNs)}`;
  sql += ` ORDER BY time ASC LIMIT ${parseInt(limit, 10)}`;
  return sql;
};

const queryAlertsSince = async(client, {sinceNs, untilNs, limit = 500}) => {
  if (!client.locals.initialized) await initDatabase(client, 'alerts');
  const sql = createAlertsSinceQuery({sinceNs, untilNs, limit});
  const res = await queryRaw(client, sql, {});
  const rows = [];
  if (res.results && res.results[0] && res.results[0].series && res.results[0].series.length) {
    const {columns, values} = res.results[0].series[0];
    for (const v of values) {
      const obj = {};
      v.forEach((val, idx) => { obj[columns[idx]] = val; });
      rows.push(obj);
    }
  }
  return rows;
};

module.exports = (logger, opts) => {
  if (typeof opts === 'string') opts = {host: opts};
  assert(opts.host);

  const cdrClient = new Influx.InfluxDB({database: 'cdrs', schemas: schemas.cdrs, ...opts});
  const alertClient = new Influx.InfluxDB({database: 'alerts', schemas: schemas.alerts, ...opts});
  const callCountClient = new Influx.InfluxDB({database: 'call_counts', schemas: schemas.call_counts, ...opts});
  const callCountSPClient = new Influx.InfluxDB({database: 'sp_call_counts', schemas: schemas.sp_call_counts, ...opts});
  // eslint-disable-next-line max-len
  const callCountAppClient = new Influx.InfluxDB({database: 'app_call_counts', schemas: schemas.app_call_counts, ...opts});
  const systemAlertClient = new Influx.InfluxDB({database: 'system_alerts', schemas: schemas.system_alerts, ...opts});
  // eslint-disable-next-line max-len
  const krispUsageClient = new Influx.InfluxDB({database: 'krisp_usage', schemas: schemas.krisp_usage, ...opts});
  // eslint-disable-next-line max-len
  const llmUsageClient = new Influx.InfluxDB({database: 'llm_usage', schemas: schemas.llm_usage, ...opts});

  cdrClient.locals = {
    db: 'cdrs',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };
  alertClient.locals = {
    db: 'alerts',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };
  callCountAppClient.locals = {
    db: 'app_call_counts',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };
  callCountSPClient.locals = {
    db: 'sp_call_counts',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };
  callCountClient.locals = {
    db: 'call_counts',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };
  systemAlertClient.locals = {
    db: 'system_alerts',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };
  krispUsageClient.locals = {
    db: 'krisp_usage',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };
  llmUsageClient.locals = {
    db: 'llm_usage',
    initialized: false,
    writing: null,
    commitSize: opts.commitSize || 1,
    commitInterval: opts.commitInterval || 10,
    data: []
  };

  const log = logger && 'function' === typeof logger.error ? logger : console;
  [cdrClient, alertClient, callCountClient, callCountSPClient, callCountAppClient,
    systemAlertClient, krispUsageClient, llmUsageClient].forEach((client) => {
    Object.assign(client.locals, {retry: [], queued: null, logger: log,
      maxRetryPoints: opts.maxRetryPoints || MAX_RETRY_POINTS});
  });

  if (opts.commitSize > 1 && opts.commitInterval && opts.commitInterval > 2) {
    /* nobody awaits a periodic flush, and writeData has logged a failure: do not
     * leave the rejection unhandled, which ends a process that has no handler */
    const flush = (client) => writeData(client).catch(() => {});
    setInterval(flush.bind(null, callCountClient), opts.commitInterval * 1000);
    setInterval(flush.bind(null, callCountSPClient), opts.commitInterval * 1000);
    setInterval(flush.bind(null, callCountAppClient), opts.commitInterval * 1000);
    setInterval(flush.bind(null, cdrClient), opts.commitInterval * 1000);
    setInterval(flush.bind(null, llmUsageClient), opts.commitInterval * 1000);
    setInterval(flush.bind(null, alertClient), opts.commitInterval * 1000);
    setInterval(flush.bind(null, krispUsageClient), opts.commitInterval * 1000);
  }

  return {
    writeCallCount: writeCallCount.bind(null, callCountClient),
    writeCallCountApp: writeCallCountApp.bind(null, callCountAppClient),
    writeCallCountSP: writeCallCountSP.bind(null, callCountSPClient),
    queryCallCounts: queryCallCounts.bind(null, callCountClient),
    queryCallCountsApp: queryCallCountsApp.bind(null, callCountAppClient),
    queryCallCountsSP: queryCallCountsSP.bind(null, callCountSPClient),
    writeCdrs: writeCdrs.bind(null, cdrClient),
    queryCdrsSP: queryCdrsSP.bind(null, cdrClient),
    queryCdrs: queryCdrs.bind(null, cdrClient),
    queryRatingCandidates: queryRatingCandidates.bind(null, cdrClient),
    writeRatedCdrs: writeRatedCdrs.bind(null, cdrClient),
    writeCallMargin: writeCallMargin.bind(null, cdrClient),
    queryDailyUsageTotals: queryDailyUsageTotals.bind(null, cdrClient),
    writeAlerts: writeAlerts.bind(null, alertClient),
    queryAlerts: queryAlerts.bind(null, alertClient),
    queryAlertsSP: queryAlertsSP.bind(null, alertClient),
    queryAlertsSince: queryAlertsSince.bind(null, alertClient),
    writeSystemAlerts: writeSystemAlerts.bind(null, systemAlertClient),
    writeKrispUsage: writeKrispUsage.bind(null, krispUsageClient),
    writeLlmUsage: writeLlmUsage.bind(null, llmUsageClient),
    queryLlmUsage: queryLlmUsage.bind(null, llmUsageClient),
    AlertType: { ...AlertType }
  };
};
