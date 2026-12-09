package io.rustdatalake.fraud

import java.util.Properties
import java.util.concurrent.{ConcurrentHashMap, Future}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.StringSerializer

/** Shared low-latency KafkaProducer for W2 `alerts` emitted from `foreachBatch`. */
object AlertProducer {
  private val producers = new ConcurrentHashMap[String, KafkaProducer[String, String]]()

  private def producerFor(broker: String): KafkaProducer[String, String] = {
    producers.computeIfAbsent(
      broker,
      _ => {
        val props = new Properties()
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
        props.put(ProducerConfig.ACKS_CONFIG, "1")
        props.put(ProducerConfig.LINGER_MS_CONFIG, "0")
        props.put(ProducerConfig.RETRIES_CONFIG, "5")
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1")
        new KafkaProducer[String, String](props)
      }
    )
  }

  def sendBatch(broker: String, topic: String, records: Iterator[(String, String)]): Unit = {
    if (!records.hasNext) return
    val producer = producerFor(broker)
    val futures = scala.collection.mutable.ArrayBuffer.empty[Future[RecordMetadata]]
    while (records.hasNext) {
      val (k, v) = records.next()
      futures += producer.send(new ProducerRecord[String, String](topic, k, v))
    }
    producer.flush()
    val it = futures.iterator
    while (it.hasNext) {
      it.next().get()
    }
  }

  def closeAll(): Unit = {
    val it = producers.values().iterator()
    while (it.hasNext) {
      try it.next().close()
      catch { case _: Throwable => () }
    }
    producers.clear()
  }
}
