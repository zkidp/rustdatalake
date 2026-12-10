package io.rustdatalake.fraud

import java.sql.Timestamp
import org.scalatest.funsuite.AnyFunSuite

/** Unit tests covering the CONTRACT.md §11 examples and edge cases (64-bit IDs > 2^53,
  * self-transfers, offset ordering, exact deduplication, and alert thresholds).
  */
final class ContractSpec extends AnyFunSuite {
  private val T0: Long = 1765238400000L // 2025-12-09T00:00:00Z

  test("bucketing formulas match CONTRACT.md §4.1") {
    assert(Contract.bucketStart(T0) === T0)
    assert(Contract.bucketStart(T0 + 9999L) === T0)
    assert(Contract.bucketStart(T0 + 10000L) === T0 + 10000L)
    assert(Contract.hourStart(T0 + 3599999L) === T0)
    assert(Contract.hourStart(T0 + 3600000L) === T0 + 3600000L)
    assert(Contract.dayStart(T0 + 86399999L) === T0)
    assert(Contract.dayStart(T0 + 86400000L) === T0 + 86400000L)
  }

  test("W1 exact merchant deduplication preserves 64-bit IDs > 2^53") {
    val bigId1 = 4992346398065154184L
    val bigId2 = 4992346398065154185L
    val s1 = Contract.updateW1Day(None, Iterator(bigId1, 1L, bigId1, bigId2))
    assert(s1.merchants.toSeq === Seq(1L, bigId1, bigId2))
    val s2 = Contract.updateW1Day(Some(s1), Iterator(bigId2, 2L, 1L))
    assert(s2.merchants.toSeq === Seq(1L, 2L, bigId1, bigId2))
    assert(Contract.w1DayJson(bigId1, T0, 4L) ===
      s"""{"account_id":$bigId1,"day":$T0,"distinct_merchants":4}""")
  }

  test("W2 fan_in example from CONTRACT.md §11 fires once on offset 10 (transfer_id=11)") {
    val th = AlertThresholds()
    // 15 transfers to account 9; i=3 repeats sender 100, so i=10 is the 10th distinct sender.
    // Deliberately shuffle input order to prove offset sorting determines trigger event.
    val events = (0 until 15).map { i =>
      val sender = if (i == 3) 100L else 100L + i
      W2DirEvent(
        account_id = 9L,
        day = T0,
        dir = Contract.DirIn,
        counterparty = sender,
        amount_cents = 50000L,
        event_time = T0 + i * 1000L,
        transfer_id = i + 1L,
        offset = i.toLong,
        event_ts = new Timestamp(T0 + i * 1000L)
      )
    }.reverse

    val (state, out) = Contract.updateW2Day(9L, T0, None, events, th)
    val alerts = out.filter(_.kind == "alert")
    val dayRows = out.filter(_.kind == "day")

    assert(alerts.size === 1)
    assert(alerts.head.rule === "fan_in")
    assert(alerts.head.trigger_event_time === T0 + 10000L)
    assert(alerts.head.trigger_transfer_id === 11L)
    assert(dayRows.size === 1)
    assert(dayRows.head.distinct_senders === 14L)
    assert(dayRows.head.distinct_receivers === 0L)

    // Subsequent batch with another new sender must NOT fire a second fan_in alert.
    val extra = Seq(
      W2DirEvent(9L, T0, Contract.DirIn, 999L, 100L, T0 + 20000L, 99L, 99L, new Timestamp(T0 + 20000L))
    )
    val (_, out2) = Contract.updateW2Day(9L, T0, Some(state), extra, th)
    assert(out2.count(_.kind == "alert") === 0)
    assert(out2.find(_.kind == "day").get.distinct_senders === 15L)
  }

  test("W2 structuring and fan_out example from CONTRACT.md §11") {
    val th = AlertThresholds()
    // 12 outgoing transfers of 950000 cents to 12 distinct receivers, plus one at exact 1000000 (excluded).
    val first = W2DirEvent(5L, T0, Contract.DirOut, 1000L, 1000000L, T0, 100L, 0L, new Timestamp(T0))
    val rest = (1 to 12).map { i =>
      W2DirEvent(
        account_id = 5L,
        day = T0,
        dir = Contract.DirOut,
        counterparty = 1000L + i,
        amount_cents = 950000L,
        event_time = T0 + i * 1000L,
        transfer_id = i.toLong,
        offset = i.toLong,
        event_ts = new Timestamp(T0 + i * 1000L)
      )
    }

    val (_, out) = Contract.updateW2Day(5L, T0, None, first +: rest, th)
    val alerts = out.filter(_.kind == "alert")
    assert(alerts.map(a => (a.rule, a.trigger_transfer_id)) === Seq(
      ("structuring", 3L),
      ("fan_out", 9L) // receiver 1000 was #1, receiver 1009 (transfer_id=9) is #10
    ))
  }

  test("W2 self-transfer counts in both senders and receivers") {
    val th = AlertThresholds(fanInMinSenders = 1L, fanOutMinReceivers = 1L, structuringMinCount = 1L)
    val events = Seq(
      W2DirEvent(42L, T0, Contract.DirOut, 42L, 950000L, T0 + 100L, 7L, 5L, new Timestamp(T0 + 100L)),
      W2DirEvent(42L, T0, Contract.DirIn, 42L, 950000L, T0 + 100L, 7L, 5L, new Timestamp(T0 + 100L))
    )
    val (_, out) = Contract.updateW2Day(42L, T0, None, events, th)
    val day = out.find(_.kind == "day").get
    assert(day.distinct_senders === 1L)
    assert(day.distinct_receivers === 1L)
    assert(out.filter(_.kind == "alert").map(_.rule).toSet === Set("fan_out", "structuring", "fan_in"))
  }
}
