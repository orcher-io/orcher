- An actor worker may now name how often it heartbeats when it registers
  (`RegisterHandlersRequest.heartbeat_interval`, protos 0.44). The engine
  then counts every wait on that worker's heartbeats (still healthy, gone,
  forgotten) for its interval rather than for the default 10 seconds, so a
  worker heartbeating every 2 seconds is taken for gone after 12 seconds of
  silence instead of a minute. A named interval is kept within 1 to 60
  seconds. Workers that name none are counted as before. Migration V136 adds
  the column that keeps the interval; while engines from before it still
  run, those count every worker as before.
