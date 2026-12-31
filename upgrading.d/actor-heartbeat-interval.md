- An actor worker may now name how often it heartbeats when it registers
  (`RegisterHandlersRequest.heartbeat_interval`, protos 0.44). A named
  interval is kept within 1 to 60 seconds. A worker whose connections to
  the engine closed is taken for gone once it has been silent for two of
  its intervals and 5 seconds more: 25 seconds for the default 10, as
  before, 7 seconds for a worker heartbeating every second. The other waits
  on its heartbeats (still healthy, gone with its connections open,
  forgotten) grow with an interval longer than 10 seconds and never get
  shorter than before. Workers that name none are counted as before.
  Migration V136 adds the column that keeps the interval; while engines from
  before it still run, those count every worker as before.
