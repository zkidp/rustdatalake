package io.rustdatalake.fraud

import java.sql.Timestamp
import java.util.Arrays

final case class AlertThresholds(
  fanInMinSenders: Long = 10L,
  fanOutMinReceivers: Long = 10L,
  structuringMinCents: Long = 900000L,
  structuringMaxCents: Long = 1000000L,
  structuringMinCount: Long = 3L
)

final case class W1DayInput(
  account_id: Long,
  day: Long,
  merchant_id: Long,
  event_ts: Timestamp
)

final case class W1DayState(merchants: Array[Long])

final case class W1DayOutput(
  account_id: Long,
  day: Long,
  distinct_merchants: Long
)

final case class W2DirEvent(
  account_id: Long,
  day: Long,
  dir: Int, // 0 = OUT (from_account), 1 = IN (to_account)
  counterparty: Long,
  amount_cents: Long,
  event_time: Long,
  transfer_id: Long,
  offset: Long,
  event_ts: Timestamp
)

final case class W2DayState(
  senders: Array[Long],
  receivers: Array[Long],
  structuringCnt: Long,
  emittedFanIn: Boolean,
  emittedFanOut: Boolean,
  emittedStructuring: Boolean
)

final case class W2DayOutput(
  kind: String, // "day" or "alert"
  account_id: Long,
  day: Long,
  distinct_senders: Long,
  distinct_receivers: Long,
  rule: String,
  trigger_event_time: Long,
  trigger_transfer_id: Long
)

object SortedLongSet {
  val Empty: Array[Long] = Array.emptyLongArray

  /** Insert `value` into a strictly ascending primitive `Array[Long]`.
    * Returns `(updatedArray, wasInserted)` without boxing.
    */
  def insert(arr: Array[Long], value: Long): (Array[Long], Boolean) = {
    val idx = Arrays.binarySearch(arr, value)
    if (idx >= 0) {
      (arr, false)
    } else {
      val ins = -idx - 1
      val next = new Array[Long](arr.length + 1)
      if (ins > 0) System.arraycopy(arr, 0, next, 0, ins)
      next(ins) = value
      if (ins < arr.length) System.arraycopy(arr, ins, next, ins + 1, arr.length - ins)
      (next, true)
    }
  }
}

object Contract {
  val BucketMs: Long = 10000L
  val HourMs: Long = 3600000L
  val DayMs: Long = 86400000L
  val SmallAmountCents: Long = 100L

  val TtlW1BucketSecs: Long = 4200L
  val TtlW1DaySecs: Long = 172800L
  val TtlW2BucketSecs: Long = 90000L
  val TtlW2DaySecs: Long = 172800L

  val DirOut: Int = 0
  val DirIn: Int = 1

  val TopicTxn: String = "txn"
  val TopicDecisions: String = "decisions"
  val TopicTransfer: String = "transfer"
  val TopicAlerts: String = "alerts"

  def bucketStart(eventTime: Long): Long = eventTime - Math.floorMod(eventTime, BucketMs)
  def hourStart(eventTime: Long): Long = eventTime - Math.floorMod(eventTime, HourMs)
  def dayStart(eventTime: Long): Long = eventTime - Math.floorMod(eventTime, DayMs)

  def w1BucketKey(accountId: Long, bucketStart: Long): String =
    s"w1:$accountId:$bucketStart"

  def w1DayKey(accountId: Long, day: Long): String =
    s"w1d:$accountId:$day"

  def w2BucketKey(accountId: Long, hourStart: Long): String =
    s"w2:$accountId:$hourStart"

  def w2DayKey(accountId: Long, day: Long): String =
    s"w2d:$accountId:$day"

  def lateDroppedKey(workload: String): String =
    s"rdl:late_dropped:$workload"

  def w1BucketJson(
    accountId: Long,
    bucketStart: Long,
    cnt: Long,
    sumCents: Long,
    maxCents: Long,
    smallCnt: Long,
    lastEventTime: Long,
    lastCityId: Long
  ): String = {
    val sb = new StringBuilder(192)
    sb.append("{\"account_id\":").append(accountId)
      .append(",\"bucket_start\":").append(bucketStart)
      .append(",\"cnt\":").append(cnt)
      .append(",\"sum_cents\":").append(sumCents)
      .append(",\"max_cents\":").append(maxCents)
      .append(",\"small_cnt\":").append(smallCnt)
      .append(",\"last_event_time\":").append(lastEventTime)
      .append(",\"last_city_id\":").append(lastCityId)
      .append('}')
      .toString()
  }

  def w1DayJson(accountId: Long, day: Long, distinctMerchants: Long): String = {
    val sb = new StringBuilder(96)
    sb.append("{\"account_id\":").append(accountId)
      .append(",\"day\":").append(day)
      .append(",\"distinct_merchants\":").append(distinctMerchants)
      .append('}')
      .toString()
  }

  def w2BucketJson(
    accountId: Long,
    hourStart: Long,
    outCnt: Long,
    outCents: Long,
    inCnt: Long,
    inCents: Long
  ): String = {
    val sb = new StringBuilder(160)
    sb.append("{\"account_id\":").append(accountId)
      .append(",\"hour_start\":").append(hourStart)
      .append(",\"out_cnt\":").append(outCnt)
      .append(",\"out_cents\":").append(outCents)
      .append(",\"in_cnt\":").append(inCnt)
      .append(",\"in_cents\":").append(inCents)
      .append('}')
      .toString()
  }

  def w2DayJson(
    accountId: Long,
    day: Long,
    distinctSenders: Long,
    distinctReceivers: Long
  ): String = {
    val sb = new StringBuilder(128)
    sb.append("{\"account_id\":").append(accountId)
      .append(",\"day\":").append(day)
      .append(",\"distinct_senders\":").append(distinctSenders)
      .append(",\"distinct_receivers\":").append(distinctReceivers)
      .append('}')
      .toString()
  }

  def alertJson(
    accountId: Long,
    day: Long,
    rule: String,
    triggerEventTime: Long,
    triggerTransferId: Long
  ): String = {
    val sb = new StringBuilder(160)
    sb.append("{\"account_id\":").append(accountId)
      .append(",\"day\":").append(day)
      .append(",\"rule\":\"").append(rule).append('"')
      .append(",\"trigger_event_time\":").append(triggerEventTime)
      .append(",\"trigger_transfer_id\":").append(triggerTransferId)
      .append('}')
      .toString()
  }

  def updateW1Day(existing: Option[W1DayState], merchantIds: Iterator[Long]): W1DayState = {
    var arr = existing.map(_.merchants).getOrElse(SortedLongSet.Empty)
    while (merchantIds.hasNext) {
      val (next, _) = SortedLongSet.insert(arr, merchantIds.next())
      arr = next
    }
    W1DayState(arr)
  }

  /** Fold one micro-batch of directional transfer events for `(accountId, day)` in exact
    * Kafka `offset` order, returning the updated state and emitted records (newly triggered
    * alerts plus the updated `w2_day_counterparties` row).
    */
  def updateW2Day(
    accountId: Long,
    day: Long,
    existing: Option[W2DayState],
    events: Seq[W2DirEvent],
    th: AlertThresholds
  ): (W2DayState, Seq[W2DayOutput]) = {
    val init = existing.getOrElse(
      W2DayState(
        senders = SortedLongSet.Empty,
        receivers = SortedLongSet.Empty,
        structuringCnt = 0L,
        emittedFanIn = false,
        emittedFanOut = false,
        emittedStructuring = false
      )
    )
    var senders = init.senders
    var receivers = init.receivers
    var structuringCnt = init.structuringCnt
    var emittedFanIn = init.emittedFanIn
    var emittedFanOut = init.emittedFanOut
    var emittedStructuring = init.emittedStructuring

    val sorted = events.sortBy(e => (e.offset, e.dir))
    val out = scala.collection.mutable.ArrayBuffer.empty[W2DayOutput]

    val it = sorted.iterator
    while (it.hasNext) {
      val e = it.next()
      if (e.dir == DirOut) {
        val (nextReceivers, inserted) = SortedLongSet.insert(receivers, e.counterparty)
        receivers = nextReceivers
        if (inserted && !emittedFanOut && receivers.length.toLong >= th.fanOutMinReceivers) {
          emittedFanOut = true
          out += W2DayOutput(
            kind = "alert",
            account_id = accountId,
            day = day,
            distinct_senders = 0L,
            distinct_receivers = 0L,
            rule = "fan_out",
            trigger_event_time = e.event_time,
            trigger_transfer_id = e.transfer_id
          )
        }
        if (e.amount_cents >= th.structuringMinCents && e.amount_cents < th.structuringMaxCents) {
          structuringCnt += 1L
          if (!emittedStructuring && structuringCnt >= th.structuringMinCount) {
            emittedStructuring = true
            out += W2DayOutput(
              kind = "alert",
              account_id = accountId,
              day = day,
              distinct_senders = 0L,
              distinct_receivers = 0L,
              rule = "structuring",
              trigger_event_time = e.event_time,
              trigger_transfer_id = e.transfer_id
            )
          }
        }
      } else {
        val (nextSenders, inserted) = SortedLongSet.insert(senders, e.counterparty)
        senders = nextSenders
        if (inserted && !emittedFanIn && senders.length.toLong >= th.fanInMinSenders) {
          emittedFanIn = true
          out += W2DayOutput(
            kind = "alert",
            account_id = accountId,
            day = day,
            distinct_senders = 0L,
            distinct_receivers = 0L,
            rule = "fan_in",
            trigger_event_time = e.event_time,
            trigger_transfer_id = e.transfer_id
          )
        }
      }
    }

    out += W2DayOutput(
      kind = "day",
      account_id = accountId,
      day = day,
      distinct_senders = senders.length.toLong,
      distinct_receivers = receivers.length.toLong,
      rule = "",
      trigger_event_time = 0L,
      trigger_transfer_id = 0L
    )

    val nextState = W2DayState(
      senders = senders,
      receivers = receivers,
      structuringCnt = structuringCnt,
      emittedFanIn = emittedFanIn,
      emittedFanOut = emittedFanOut,
      emittedStructuring = emittedStructuring
    )
    (nextState, out.toSeq)
  }
}
