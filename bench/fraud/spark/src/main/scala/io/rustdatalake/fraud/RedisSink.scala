package io.rustdatalake.fraud

import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import redis.clients.jedis.{JedisPool, JedisPoolConfig}

/** Shared thread-safe JedisPool for pipelined Redis upserts inside `foreachBatch`. */
object RedisSink {
  private val PipelineChunkSize = 1000
  private val pools = new ConcurrentHashMap[String, JedisPool]()

  private def poolFor(host: String, port: Int): JedisPool = {
    val key = s"$host:$port"
    pools.computeIfAbsent(
      key,
      _ => {
        val cfg = new JedisPoolConfig()
        cfg.setMaxTotal(16)
        cfg.setMaxIdle(8)
        cfg.setMinIdle(2)
        cfg.setMaxWait(Duration.ofSeconds(30))
        cfg.setTestOnBorrow(false)
        cfg.setJmxEnabled(false)
        new JedisPool(cfg, host, port, 10000)
      }
    )
  }

  def writeBatch(host: String, port: Int, entries: Iterator[(String, String, Long)]): Unit = {
    if (!entries.hasNext) return
    val jedis = poolFor(host, port).getResource
    try {
      var pipe = jedis.pipelined()
      var count = 0
      while (entries.hasNext) {
        val (k, v, ttl) = entries.next()
        pipe.setex(k, ttl, v)
        count += 1
        if (count >= PipelineChunkSize) {
          pipe.sync()
          pipe = jedis.pipelined()
          count = 0
        }
      }
      if (count > 0) {
        pipe.sync()
      }
    } finally {
      jedis.close()
    }
  }

  def setString(host: String, port: Int, key: String, value: String, ttlSecs: Long): Unit = {
    val jedis = poolFor(host, port).getResource
    try {
      jedis.setex(key, ttlSecs, value)
    } finally {
      jedis.close()
    }
  }

  def closeAll(): Unit = {
    val it = pools.values().iterator()
    while (it.hasNext) {
      try it.next().close()
      catch { case _: Throwable => () }
    }
    pools.clear()
  }
}
