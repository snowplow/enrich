/*
 * Copyright (c) 2012-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.enrich.common.enrichments

import cats.syntax.either._
import org.joda.time.DateTime
import org.joda.time.DateTimeZone
import org.specs2.Specification
import org.specs2.matcher.DataTables

import com.snowplowanalytics.snowplow.enrich.common.utils.AtomicError

class ExtractEventTypeSpec extends Specification with DataTables {
  def is = s2"""
  extractEventType should return the event name for any valid event code         $e1
  extractEventType should return a validation failure for any invalid event code $e2
  formatCollectorTstamp should validate collector timestamps                     $e3
  extractTimestamp should validate timestamps                                    $e4
  """

  val FieldName = "e"
  def err(value: String): AtomicError =
    AtomicError.ParseError("Not a valid event type", FieldName, Option(value))

  def e1 =
    "SPEC NAME" || "INPUT VAL" | "EXPECTED OUTPUT" |
      "transaction" !! "tr" ! "transaction" |
      "transaction item" !! "ti" ! "transaction_item" |
      "page view" !! "pv" ! "page_view" |
      "page ping" !! "pp" ! "page_ping" |
      "unstructured event" !! "ue" ! "unstruct" |
      "structured event" !! "se" ! "struct" |
      "structured event (legacy)" !! "ev" ! "struct" |
      "ad impression (legacy)" !! "ad" ! "ad_impression" |> { (_, input, expected) =>
      EventEnrichments.extractEventType(FieldName, input) must beRight(expected)
    }

  def e2 =
    "SPEC NAME" || "INPUT VAL" | "EXPECTED OUTPUT" |
      "null" !! null ! err(null) |
      "empty string" !! "" ! err("") |
      "unrecognized #1" !! "e" ! err("e") |
      "unrecognized #2" !! "evnt" ! err("evnt") |> { (_, input, expected) =>
      EventEnrichments.extractEventType(FieldName, input) must beLeft(expected)
    }

  val SeventiesTstamp = new DateTime(0, DateTimeZone.UTC)
  val BCTstamp = SeventiesTstamp.minusYears(2000)
  val FarAwayTstamp = SeventiesTstamp.plusYears(10000)
  def e3 =
// format: off
    "SPEC NAME"          || "INPUT VAL"     | "EXPECTED OUTPUT" |
    "Negative timestamp" !! BCTstamp        ! AtomicError.ParseError("Formatted as -0030-01-01 00:00:00.000 is not Redshift-compatible", "collector_tstamp", Some(BCTstamp.toString)).asLeft |
    ">10k timestamp"     !! FarAwayTstamp   ! AtomicError.ParseError("Formatted as 11970-01-01 00:00:00.000 is not Redshift-compatible", "collector_tstamp", Some(FarAwayTstamp.toString)).asLeft |
    "Valid timestamp"    !! SeventiesTstamp ! "1970-01-01 00:00:00.000".asRight |> {
// format: on
      (_, input, expected) =>
        EventEnrichments.formatCollectorTstamp(input) must_== expected
    }

  def e4 =
    "SPEC NAME" || "INPUT VAL" | "EXPECTED OUTPUT" |
      "Not long" !! (("f", "v")) ! AtomicError.ParseError("Not in the expected format: ms since epoch", "f", Some("v")).asLeft |
      "Too long" !! (("f", "1111111111111111")) ! AtomicError
        .ParseError(
          "Formatting as 37179-09-17 07:18:31.111 is not Redshift-compatible",
          "f",
          Some("1111111111111111")
        )
        .asLeft |
      "Negative year" !! (("f", "-62167219200001")) ! AtomicError
        .ParseError(
          "Formatting as -0001-12-31 23:59:59.999 is not Redshift-compatible",
          "f",
          Some("-62167219200001")
        )
        .asLeft |
      "Valid ts" !! (("f", "1")) ! "1970-01-01 00:00:00.001".asRight |> { (_, input, expected) =>
      EventEnrichments.extractTimestamp(input._1, input._2) must_== expected
    }
}

class DerivedTimestampSpec extends Specification with DataTables {
  def is = s2"""
  getDerivedTimestamp should correctly calculate the derived timestamp $e1"""

  def e1 =
    "SPEC NAME" || "DVCE_CREATED_TSTAMP" | "DVCE_SENT_TSTAMP" | "COLLECTOR_TSTAMP" | "TRUE_TSTAMP" | "EXPECTED DERIVED_TSTAMP" |
      "No dvce_sent_tstamp" !! "2014-04-29 12:00:54.555" ! null ! "2014-04-29 09:00:54.000" ! null ! "2014-04-29 09:00:54.000" |
      "No dvce_created_tstamp" !! null ! null ! "2014-04-29 09:00:54.000" ! null ! "2014-04-29 09:00:54.000" |
      "No collector_tstamp" !! null ! null ! null ! null ! null |
      "dvce_sent_tstamp before dvce_created_tstamp" !! "2014-04-29 09:00:54.001" ! "2014-04-29 09:00:54.000" ! "2014-04-29 09:00:54.000" ! null ! "2014-04-29 09:00:54.000" |
      "dvce_sent_tstamp after dvce_created_tstamp" !! "2014-04-29 09:00:54.000" ! "2014-04-29 09:00:54.001" ! "2014-04-29 09:00:54.000" ! null ! "2014-04-29 09:00:53.999" |
      "dvce_sent_tstamp >1 month after dvce_created_tstamp" !! "2024-06-30 09:00:00.000" ! "2024-08-09 09:00:00.000" ! "2024-08-09 09:00:00.000" ! null ! "2024-06-30 09:00:00.000" |
      // Period bug: April also has 30 days; Apr 30 + 1m = May 30, +10d = Jun 9; backward: Jun 9 -1m = May 9, -10d = Apr 29 (off by 1)
      "end of 30-day month (April) crosses month boundary" !! "2024-04-30 09:00:00.000" ! "2024-06-09 09:00:00.000" ! "2024-06-09 09:00:00.000" ! null ! "2024-04-30 09:00:00.000" |
      // Period bug: same asymmetry crossing a year boundary; Nov 30 + 1m = Dec 30, +10d = Jan 9; backward: Jan 9 -1m = Dec 9, -10d = Nov 29 (off by 1)
      "end of 30-day month (November) crosses year boundary" !! "2024-11-30 09:00:00.000" ! "2025-01-09 09:00:00.000" ! "2025-01-09 09:00:00.000" ! null ! "2024-11-30 09:00:00.000" |
      // Period bug: Feb 29 + 1m = Mar 29, +3d = Apr 1; backward: Apr 1 -1m = Mar 1, -3d = Feb 27 (off by 2!)
      "leap day as dvce_created_tstamp" !! "2024-02-29 09:00:00.000" ! "2024-04-01 09:00:00.000" ! "2024-04-01 09:00:00.000" ! null ! "2024-02-29 09:00:00.000" |
      // Period bug: non-leap Feb clamps Jan 29 to Feb 28; Jan 29 +1m = Feb 28, +3d = Mar 3; backward: Mar 3 -1m = Feb 3, -3d = Jan 31 (wrong by 2, wrong direction!)
      "non-leap Feb clamps late-January start date" !! "2023-01-29 09:00:00.000" ! "2023-03-03 09:00:00.000" ! "2023-03-03 09:00:00.000" ! null ! "2023-01-29 09:00:00.000" |
      // Period bug: same June 30 asymmetry but with collector_tstamp != dvce_sent_tstamp (more realistic)
      "collector_tstamp later than dvce_sent_tstamp, crosses month boundary" !! "2024-06-30 09:00:00.000" ! "2024-08-09 09:00:00.000" ! "2024-08-09 11:30:00.000" ! null ! "2024-06-30 11:30:00.000" |
      // No month component in the Period — exact millisecond arithmetic, no asymmetry
      "delay within a single month" !! "2024-06-15 09:00:00.000" ! "2024-06-25 09:00:00.000" ! "2024-06-25 09:00:00.000" ! null ! "2024-06-15 09:00:00.000" |
      // Period has months but zero residual days — symmetric because day-of-month is equal
      "delay of exactly one calendar month same day" !! "2024-06-15 09:00:00.000" ! "2024-07-15 09:00:00.000" ! "2024-07-15 09:00:00.000" ! null ! "2024-06-15 09:00:00.000" |
      // Period contains only years, no months or days — exact and symmetric
      "multi-year delay on anniversary day" !! "2020-06-15 09:00:00.000" ! "2024-06-15 09:00:00.000" ! "2024-06-15 09:00:00.000" ! null ! "2020-06-15 09:00:00.000" |
      // Sub-millisecond domain: Period has no calendar fields, just millis — collector != sent
      "sub-second delay with collector before sent" !! "2024-06-15 09:00:00.000" ! "2024-06-15 09:00:00.010" ! "2024-06-15 09:00:00.005" ! null ! "2024-06-15 08:59:59.995" |
      "true_tstamp override" !! "2014-04-29 09:00:54.001" ! "2014-04-29 09:00:54.000" ! "2014-04-29 09:00:54.000" ! "2000-01-01 00:00:00.000" ! "2000-01-01 00:00:00.000" |> {

      (_, created, sent, collected, truth, expected) =>
        EventEnrichments.getDerivedTimestamp(
          Option(sent),
          Option(created),
          Option(collected),
          Option(truth)
        ) must beRight(Option(expected))
    }
}
