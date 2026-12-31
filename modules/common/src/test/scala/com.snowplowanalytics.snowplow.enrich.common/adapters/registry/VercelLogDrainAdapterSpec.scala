/*
 * Copyright (c) 2014-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.enrich.common.adapters.registry

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.testing.specs2.CatsEffect
import cats.syntax.option._

import org.joda.time.DateTime

import com.snowplowanalytics.snowplow.badrows.FailureDetails

import org.specs2.Specification
import org.specs2.matcher.ValidatedMatchers

import com.snowplowanalytics.snowplow.enrich.common.adapters.RawEvent
import com.snowplowanalytics.snowplow.enrich.common.adapters.registry.Adapter.Adapted
import com.snowplowanalytics.snowplow.enrich.common.loaders.CollectorPayload
import com.snowplowanalytics.snowplow.enrich.common.SpecHelpers

class VercelLogDrainAdapterSpec extends Specification with ValidatedMatchers with CatsEffect {

  def is = s2"""
  toRawEvents should map a real Vercel log drain payload to page views                      $e1
  toRawEvents should build the page URL from scheme, host and path (incl. query string)    $e2
  toRawEvents should default the scheme to https and fall back to the top-level host       $e3
  toRawEvents should set refr when proxy.referer is present                                 $e4
  toRawEvents should let aid in the request querystring override the default               $e5
  toRawEvents should not record the IP address when the SP-Anonymous header is present      $e6
  toRawEvents should skip entries without a proxy object                                    $e7
  toRawEvents should skip background revalidations (proxy.statusCode -1)                   $e8
  toRawEvents should keep only the first entry for a given requestId                        $e9
  toRawEvents should keep only user agents matching the user_agents filter                  $e10
  toRawEvents should drop paths matching the exclude_paths filter                           $e11
  toRawEvents should return an empty list when all entries are filtered out                 $e12
  toRawEvents should fail for an empty body                                                 $e13
  toRawEvents should fail for invalid JSON                                                  $e14
  toRawEvents should fail when one of the lines is not valid JSON                           $e15
  toRawEvents should ignore blank lines and accept a body with no entries                   $e16
  toRawEvents should handle CRLF line endings and a trailing newline                        $e17
  toRawEvents should fail for a JSON array body                                             $e18
  toRawEvents should accept the content type case-insensitively and with parameters         $e19
  toRawEvents should fail when the content type is missing                                  $e20
  toRawEvents should fail when the content type is not application/x-ndjson                 $e21
  toRawEvents should derive a stable, valid UUID event ID from the requestId               $e22
  toRawEvents should not set an event ID when the requestId is missing                      $e23
  toRawEvents should support exact, prefix-and-suffix and catch-all exclude_paths patterns   $e24
  toRawEvents should fail when an exclude_paths pattern has more than one *                 $e25
  PathPattern should not let the prefix and the suffix overlap                              $e26
  toRawEvents should fall back to the default aid when aid is empty or blank                $e27
  toRawEvents should not match user agents longer than the useragent limit                  $e28
  toRawEvents should keep over-long user agents when there is no user_agents filter         $e29
  toRawEvents should fail when a filter has too many patterns                               $e30
  toRawEvents should fail when a filter pattern is too long                                 $e31
  toRawEvents should deduplicate requestIds that share a hash code                          $e32
  """

  val useragentLimit = 100
  val adapter = VercelLogDrainAdapter(useragentLimit)

  object Shared {
    val api = CollectorPayload.Api("com.vercel", "v1")
    val source = CollectorPayload.Source("ssc-2.0.0-kinesis", "UTF-8", "collector.example.com".some)
    val context = CollectorPayload.Context(
      DateTime.parse("2020-01-01T00:00:00.000Z"),
      "1.2.3.4".some,
      "VercelDrain/1.0 (+https://vercel.com/docs/drains)".some,
      None,
      Nil,
      None
    )
  }

  // Example entries from a real Vercel log drain
  val realEntry1 =
    """{"id":"1793194101769602224153890348","timestamp":1793194101769,"requestId":"5pwx4-1793194101736-25c4a60194f1","executionRegion":"iad1","level":"info","proxy":{"timestamp":1793194101736,"cacheId":"-","scheme":"https","clientIp":"44.211.32.110","vercelCache":"HIT","vercelId":"5pwx4-1793194101736-25c4a60194f1","region":"iad1","method":"GET","path":"/","pathType":"STATIC","statusCode":206,"host":"generativeui.guide","userAgent":["Slackbot-LinkExpanding 1.0 (+https://api.slack.com/robots)"]},"projectId":"prj_8C8WRcHc31i8NRzSPAaThbUD2Y0B","projectName":"guide-generativeui","deploymentId":"dpl_AXsjGRfZonC3o4UBNooVNoefSXeT","source":"static","host":"generativeui.guide","environment":"production","ja4Digest":"t13d3113h1_e8f1e7e78f70_ce5650b735ce"}"""
  val realEntry2 =
    """{"id":"1793194102118116304786382611","timestamp":1793194102118,"requestId":"z5wrm-1793194102111-4e58a72ea279","executionRegion":"iad1","level":"info","proxy":{"cacheId":"-","statusCode":200,"vercelId":"z5wrm-1793194102111-4e58a72ea279","region":"iad1","timestamp":1793194102111,"userAgent":["Slackbot 1.0 (+https://api.slack.com/robots)"],"path":"/favicon.svg","pathType":"STATIC","vercelCache":"HIT","clientIp":"3.238.255.156","scheme":"https","host":"generativeui.guide","method":"GET"},"projectId":"prj_8C8WRcHc31i8NRzSPAaThbUD2Y0B","projectName":"guide-generativeui","deploymentId":"dpl_AXsjGRfZonC3o4UBNooVNoefSXeT","source":"static","host":"generativeui.guide","path":"favicon.svg","environment":"production","ja4Digest":"t13d3113h1_e8f1e7e78f70_ce5650b735ce"}"""
  val realPayload = ndjson(realEntry1, realEntry2)

  private def ndjson(lines: String*): String = lines.mkString("\n")

  private def entry(
    requestId: String = "req-1",
    path: String = "/page",
    userAgent: String = "Mozilla/5.0 (compatible; ClaudeBot/1.0)",
    extraProxyFields: String = ""
  ): String =
    s"""{"id":"1","timestamp":1700000000100,"requestId":"$requestId","source":"lambda","host":"example.com",""" +
      s""""proxy":{"timestamp":1700000000000,"method":"GET","scheme":"https","host":"example.com","path":"$path",""" +
      s""""userAgent":["$userAgent"],"region":"iad1","clientIp":"203.0.113.42"$extraProxyFields}}"""

  private def mkPayload(
    body: Option[String],
    querystring: List[(String, String)] = Nil,
    headers: List[String] = Nil,
    contentType: Option[String] = "application/x-ndjson".some
  ): CollectorPayload =
    SpecHelpers.collectorPayload(
      api = Shared.api,
      querystring = SpecHelpers.toNameValuePairs(querystring: _*),
      contentType = contentType,
      body = body,
      source = Shared.source,
      context = Shared.context.copy(headers = headers)
    )

  private def run(payload: CollectorPayload): IO[Adapted] =
    adapter.toRawEvents(payload, SpecHelpers.client, SpecHelpers.registryLookup, 40)

  private def events(
    body: String,
    querystring: List[(String, String)] = Nil,
    headers: List[String] = Nil
  )(
    check: List[RawEvent] => org.specs2.execute.Result
  ) =
    run(mkPayload(body.some, querystring, headers)).map(_ must beValid.like { case evs => check(evs) })

  def e1 =
    events(realPayload) { evs =>
      evs.map(_.parameters) must_== List(
        Map(
          "tv" -> "com.vercel/v1".some,
          "e" -> "pv".some,
          "p" -> "srv".some,
          "aid" -> "vercel".some,
          "url" -> "https://generativeui.guide/".some,
          "ttm" -> "1793194101736".some,
          "eid" -> VercelLogDrainAdapter.eventId("5pwx4-1793194101736-25c4a60194f1").some
        ),
        Map(
          "tv" -> "com.vercel/v1".some,
          "e" -> "pv".some,
          "p" -> "srv".some,
          "aid" -> "vercel".some,
          "url" -> "https://generativeui.guide/favicon.svg".some,
          "ttm" -> "1793194102111".some,
          "eid" -> VercelLogDrainAdapter.eventId("z5wrm-1793194102111-4e58a72ea279").some
        )
      ) and
        (evs.map(_.context.ipAddress) must_== List("44.211.32.110".some, "3.238.255.156".some)) and
        (evs.map(_.context.useragent) must_== List(
          "Slackbot-LinkExpanding 1.0 (+https://api.slack.com/robots)".some,
          "Slackbot 1.0 (+https://api.slack.com/robots)".some
        )) and
        (evs.map(_.context.timestamp) must_== List(Shared.context.timestamp, Shared.context.timestamp)) and
        (evs.map(_.context.headers) must_== List(Nil, Nil))
    }

  def e2 =
    events(entry(path = "/docs/page?ref=chatgpt&x=1", extraProxyFields = ""","scheme":"http"""")) { evs =>
      evs.map(_.parameters.get("url")) must_== List(Some("http://example.com/docs/page?ref=chatgpt&x=1".some))
    }

  def e3 = {
    val body = """{"requestId":"r","host":"top.example.com","proxy":{"path":"/a","userAgent":["ua"]}}"""
    events(body) { evs =>
      (evs.map(_.parameters.get("url")) must_== List(Some("https://top.example.com/a".some))) and
        (evs.map(_.context.ipAddress) must_== List(None)) and
        (evs.map(_.parameters.get("ttm")) must_== List(None))
    }
  }

  def e4 =
    events(entry(extraProxyFields = ""","referer":"https://www.google.com/"""")) { evs =>
      evs.map(_.parameters.get("refr")) must_== List(Some("https://www.google.com/".some))
    }

  def e5 =
    events(ndjson(entry(requestId = "a"), entry(requestId = "b")), querystring = List("aid" -> "my-site")) { evs =>
      evs.map(_.parameters.get("aid")) must_== List(Some("my-site".some), Some("my-site".some))
    }

  def e6 =
    events(entry(), headers = List("SP-Anonymous: *", "User-Agent: VercelDrain/1.0")) { evs =>
      (evs.map(_.context.ipAddress) must_== List(None)) and
        (evs.map(_.context.headers) must_== List(List("SP-Anonymous: *")))
    }

  def e7 = {
    val buildLog = """{"id":"2","timestamp":1,"source":"build","type":"stdout","message":"Build completed","host":"example.com"}"""
    events(ndjson(buildLog, entry())) { evs =>
      evs.map(_.parameters.get("url")) must_== List(Some("https://example.com/page".some))
    }
  }

  def e8 =
    events(ndjson(entry(requestId = "a", extraProxyFields = ""","statusCode":-1"""), entry(requestId = "b", path = "/kept"))) { evs =>
      evs.map(_.parameters.get("url")) must_== List(Some("https://example.com/kept".some))
    }

  def e9 =
    events(ndjson(entry(requestId = "a", path = "/first"), entry(requestId = "a", path = "/second"), entry(requestId = "b"))) { evs =>
      evs.map(_.parameters.get("url")) must_== List(
        Some("https://example.com/first".some),
        Some("https://example.com/page".some)
      )
    }

  def e10 = {
    val body = ndjson(
      entry(requestId = "a", userAgent = "Mozilla/5.0 (compatible; ClaudeBot/1.0)"),
      entry(requestId = "b", userAgent = "Mozilla/5.0 (Macintosh) Safari/605.1.15"),
      entry(requestId = "c", userAgent = "Mozilla/5.0 AppleWebKit/537.36; compatible; GPTBot/1.2")
    )
    events(body, querystring = List("user_agents" -> "claude, gptbot,")) { evs =>
      evs.flatMap(_.context.useragent) must_== List(
        "Mozilla/5.0 (compatible; ClaudeBot/1.0)",
        "Mozilla/5.0 AppleWebKit/537.36; compatible; GPTBot/1.2"
      )
    }
  }

  def e11 = {
    val body = ndjson(
      entry(requestId = "a", path = "/images/Cat.PNG"),
      entry(requestId = "b", path = "/style.css?v=123"),
      entry(requestId = "c", path = "/_next/image?url=%2Fa.jpg&w=64"),
      entry(requestId = "d", path = "/blog/post"),
      entry(requestId = "e", path = "/llms.txt"),
      entry(requestId = "f", path = "/png-guide")
    )
    events(body, querystring = List("exclude_paths" -> "*.png,*.css,/_next/*")) { evs =>
      evs.flatMap(_.parameters.get("url").flatten) must_== List(
        "https://example.com/blog/post",
        "https://example.com/llms.txt",
        "https://example.com/png-guide"
      )
    }
  }

  def e12 =
    events(realPayload, querystring = List("user_agents" -> "claude")) { evs =>
      evs must beEmpty
    }

  def e13 =
    run(mkPayload(None)).map(_ must beInvalid)

  def e14 =
    run(mkPayload("not json".some)).map(_ must beInvalid)

  def e15 =
    run(mkPayload(ndjson(entry(), "not json").some)).map(_ must beInvalid)

  def e16 =
    events("\n  \n") { evs =>
      evs must beEmpty
    }

  def e17 =
    events(s"$realEntry1\r\n\r\n$realEntry2\r\n") { evs =>
      evs.map(_.parameters.get("url")) must_== List(
        Some("https://generativeui.guide/".some),
        Some("https://generativeui.guide/favicon.svg".some)
      )
    }

  // A JSON array spread across one line is valid JSON, but not a log entry, so nothing is emitted.
  // Spread across several lines (pretty-printed), its lines are not valid JSON on their own.
  def e18 =
    run(mkPayload(s"[\n$realEntry1,\n$realEntry2\n]".some)).map(_ must beInvalid)

  def e19 =
    run(mkPayload(realPayload.some, contentType = "Application/X-NDJSON; charset=utf-8".some))
      .map(_ must beValid.like { case evs => evs must haveSize(2) })

  def e20 =
    run(mkPayload(realPayload.some, contentType = None)).map(
      _ must beInvalid(
        NonEmptyList.one(
          FailureDetails.AdapterFailure.InputData("contentType", None, "no content type: expected application/x-ndjson")
        )
      )
    )

  def e21 =
    run(mkPayload(s"[$realEntry1,$realEntry2]".some, contentType = "application/json".some)).map(
      _ must beInvalid(
        NonEmptyList.one(
          FailureDetails.AdapterFailure.InputData(
            "contentType",
            "application/json".some,
            "expected application/x-ndjson: make sure the Vercel drain uses the NDJSON format"
          )
        )
      )
    )

  def e22 = {
    val body = ndjson(entry(requestId = "a"), entry(requestId = "b"))
    for {
      first <- run(mkPayload(body.some))
      second <- run(mkPayload(body.some))
    } yield {
      val ids = first.toOption.toList.flatten.map(_.parameters.get("eid").flatten)
      (ids must haveSize(2)) and
        (ids.distinct must haveSize(2)) and
        (ids must contain(beSome(beMatching("[0-9a-f]{8}-[0-9a-f]{4}-3[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"))).forall) and
        (second.toOption.toList.flatten.map(_.parameters.get("eid").flatten) must_== ids)
    }
  }

  def e23 = {
    val body = """{"host":"example.com","proxy":{"path":"/a","userAgent":["ua"]}}"""
    events(body) { evs =>
      evs.map(_.parameters.get("eid")) must_== List(None)
    }
  }

  def e24 = {
    val body = ndjson(
      entry(requestId = "a", path = "/Robots.txt"),
      entry(requestId = "b", path = "/robots.txt.bak"),
      entry(requestId = "c", path = "/static/js/app.js.map"),
      entry(requestId = "d", path = "/static/js/app.js"),
      entry(requestId = "e", path = "/app.js.map")
    )
    for {
      some <- run(mkPayload(body.some, querystring = List("exclude_paths" -> "/robots.txt,/static/*.map")))
      all <- run(mkPayload(body.some, querystring = List("exclude_paths" -> "*")))
    } yield (some must beValid.like {
      case evs =>
        evs.flatMap(_.parameters.get("url").flatten) must_== List(
          "https://example.com/robots.txt.bak",
          "https://example.com/static/js/app.js",
          "https://example.com/app.js.map"
        )
    }) and (all must beValid(List.empty[RawEvent]))
  }

  def e25 =
    run(mkPayload(entry().some, querystring = List("exclude_paths" -> "*.png,/a*/b*"))).map(
      _ must beInvalid(
        NonEmptyList.one(
          FailureDetails.AdapterFailure.InputData("exclude_paths", "/a*/b*".some, "a path pattern can contain at most one *")
        )
      )
    )

  def e26 = {
    val pattern = VercelLogDrainAdapter.PathPattern.parse("/a*a")
    (pattern must beRight(VercelLogDrainAdapter.PathPattern("/a", "a".some))) and
      (pattern.map(_.matches("/a")) must beRight(false)) and
      (pattern.map(_.matches("/aa")) must beRight(true)) and
      (pattern.map(_.matches("/abca")) must beRight(true))
  }

  def e27 =
    for {
      empty <- run(mkPayload(entry().some, querystring = List("aid" -> "")))
      blank <- run(mkPayload(entry().some, querystring = List("aid" -> "  ")))
    } yield List(empty, blank).map(_.map(_.map(_.parameters.get("aid")))) must_== List(
      cats.data.Validated.Valid(List(Some("vercel".some))),
      cats.data.Validated.Valid(List(Some("vercel".some)))
    )

  def e28 = {
    def ua(length: Int): String = "ClaudeBot/1.0 " + "x" * (length - 14)
    val body = ndjson(
      entry(requestId = "a", userAgent = ua(useragentLimit)),
      entry(requestId = "b", userAgent = ua(useragentLimit + 1))
    )
    events(body, querystring = List("user_agents" -> "claudebot")) { evs =>
      evs.flatMap(_.context.useragent).map(_.length) must_== List(useragentLimit)
    }
  }

  def e29 = {
    val longUa = "ClaudeBot/1.0 " + "x" * useragentLimit
    events(entry(userAgent = longUa)) { evs =>
      evs.flatMap(_.context.useragent) must_== List(longUa)
    }
  }

  def e30 = {
    def patterns(n: Int): String = (1 to n).map(i => s"/p$i").mkString(",")
    val max = VercelLogDrainAdapter.MaxPatterns
    for {
      uaOk <- run(mkPayload(entry().some, querystring = List("user_agents" -> patterns(max))))
      uaTooMany <- run(mkPayload(entry().some, querystring = List("user_agents" -> patterns(max + 1))))
      pathsOk <- run(mkPayload(entry().some, querystring = List("exclude_paths" -> patterns(max))))
      pathsTooMany <- run(mkPayload(entry().some, querystring = List("exclude_paths" -> patterns(max + 1))))
    } yield (uaOk must beValid) and
      (pathsOk must beValid) and
      (uaTooMany must beInvalid(
        NonEmptyList.one(
          FailureDetails.AdapterFailure.InputData("user_agents",
                                                  patterns(max + 1).some,
                                                  s"there can be at most $max patterns, found ${max + 1}"
          )
        )
      )) and
      (pathsTooMany must beInvalid(
        NonEmptyList.one(
          FailureDetails.AdapterFailure
            .InputData("exclude_paths", patterns(max + 1).some, s"there can be at most $max patterns, found ${max + 1}")
        )
      ))
  }

  def e31 = {
    val max = VercelLogDrainAdapter.MaxPatternLength
    val ok = "/" + "a" * (max - 1)
    val tooLong = "/" + "a" * max
    def failure(name: String) =
      NonEmptyList.one(FailureDetails.AdapterFailure.InputData(name, tooLong.some, s"a pattern can be at most $max characters long"))
    for {
      uaOk <- run(mkPayload(entry().some, querystring = List("user_agents" -> s"claude,$ok")))
      uaTooLong <- run(mkPayload(entry().some, querystring = List("user_agents" -> s"claude,$tooLong")))
      pathsOk <- run(mkPayload(entry().some, querystring = List("exclude_paths" -> s"*.png,$ok")))
      pathsTooLong <- run(mkPayload(entry().some, querystring = List("exclude_paths" -> s"*.png,$tooLong")))
    } yield (uaOk must beValid) and
      (pathsOk must beValid) and
      (uaTooLong must beInvalid(failure("user_agents"))) and
      (pathsTooLong must beInvalid(failure("exclude_paths")))
  }

  // "Aa" and "BB" have the same hash code, so all 2^n strings made of n such blocks do too
  def e32 = {
    val ids = (0 until 12).foldLeft(List(""))((acc, _) => acc.flatMap(s => List(s + "Aa", s + "BB")))
    val body = ndjson((ids ++ ids).map(id => entry(requestId = id, path = s"/$id")): _*)
    events(body) { evs =>
      (ids.map(_.hashCode).distinct must haveSize(1)) and
        (evs.flatMap(_.parameters.get("url").flatten) must_== ids.map(id => s"https://example.com/$id"))
    }
  }
}
