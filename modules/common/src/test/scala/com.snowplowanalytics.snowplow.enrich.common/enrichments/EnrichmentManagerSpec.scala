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

import org.apache.commons.codec.digest.DigestUtils

import org.specs2.mutable.Specification
import org.specs2.matcher.{EitherMatchers, MatchResult}

import cats.effect.IO
import cats.effect.testing.specs2.CatsEffect

import cats.implicits._
import cats.data.{Ior, NonEmptyList}

import io.circe.Json
import io.circe.literal._
import io.circe.parser.{parse => jparse}
import io.circe.syntax._

import org.joda.time.DateTime

import com.snowplowanalytics.snowplow.badrows._
import com.snowplowanalytics.snowplow.badrows.{Failure => BadRowFailure}

import com.snowplowanalytics.snowplow.enrich.common.enrichments.Failure

import com.snowplowanalytics.iglu.core.{SchemaCriterion, SchemaKey, SchemaVer, SelfDescribingData}
import com.snowplowanalytics.iglu.core.circe.implicits._

import com.snowplowanalytics.snowplow.enrich.common.{QueryStringParameters, RawEventParameters}
import com.snowplowanalytics.snowplow.enrich.common.loaders._
import com.snowplowanalytics.snowplow.enrich.common.adapters.RawEvent
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.pii.{
  PiiMutators,
  PiiPseudonymizerEnrichment,
  PiiStrategyPseudonymize
}
import com.snowplowanalytics.snowplow.enrich.common.outputs.EnrichedEvent
import com.snowplowanalytics.snowplow.enrich.common.utils.{AtomicError, OptionIor}
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.{
  AnonIPv4Octets,
  AnonIPv6Segments,
  AnonIpEnrichment,
  AsnLookupsEnrichment,
  BotDetectionEnrichment,
  CrossNavigationEnrichment,
  EventSpecEnrichment,
  HttpHeaderExtractorEnrichment,
  IabEnrichment,
  IpLookupsEnrichment,
  JavascriptScriptEnrichment,
  RefererParserEnrichment,
  UserAgentUtilsEnrichment,
  YauaaEnrichment
}
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.EnrichmentConf.UaParserConf
import com.snowplowanalytics.snowplow.enrich.common.enrichments.registry.JavascriptScriptEnrichmentSpec.createJsEnrichment
import com.snowplowanalytics.snowplow.enrich.common.AcceptInvalid
import com.snowplowanalytics.snowplow.enrich.common.SpecHelpers
import com.snowplowanalytics.snowplow.enrich.common.SpecHelpers._

class EnrichmentManagerSpec extends Specification with EitherMatchers with CatsEffect {
  import EnrichmentManagerSpec._

  "enrichEvent" should {

    "set all atomic fields from tracker payload fields" >> {

      val tests: List[(String, String, EnrichedEvent => MatchResult[Any])] = List(
        ("e", "pp", _.event must beEqualTo("page_ping")),
        ("ip", "192.168.0.1", _.user_ipaddress must beEqualTo("192.168.0.1")),
        ("aid", "myapp", _.app_id must beEqualTo("myapp")),
        ("p", "web", _.platform must beEqualTo("web")),
        ("tid", "42", _.txn_id must beEqualTo(42)),
        ("uid", "myuser", _.user_id must beEqualTo("myuser")),
        ("duid", "myduid", _.domain_userid must beEqualTo("myduid")),
        ("nuid", "mynuid", _.network_userid must beEqualTo("mynuid")),
        ("ua", "myua", _.useragent must beEqualTo("myua")),
        ("fp", "myfp", _.user_fingerprint must beEqualTo("myfp")),
        ("vid", "42", _.domain_sessionidx must beEqualTo(42)),
        ("sid", "6e6e6d0f-f191-4249-8ac8-469db39332a3", _.domain_sessionid must beEqualTo("6e6e6d0f-f191-4249-8ac8-469db39332a3")),
        ("dtm", "1735693323000", _.dvce_created_tstamp must beEqualTo("2025-01-01 01:02:03.000")),
        ("ttm", "1735693323000", _.true_tstamp must beEqualTo("2025-01-01 01:02:03.000")),
        ("stm", "1735693323000", _.dvce_sent_tstamp must beEqualTo("2025-01-01 01:02:03.000")),
        ("tna", "mytna", _.name_tracker must beEqualTo("mytna")),
        ("tv", "mytv", _.v_tracker must beEqualTo("mytv")),
        ("cv", "mycv", _.v_collector must beEqualTo("mycv")),
        ("lang", "mylang", _.br_lang must beEqualTo("mylang")),
        ("f_pdf", "1", _.br_features_pdf must beEqualTo(1)),
        ("f_fla", "1", _.br_features_flash must beEqualTo(1)),
        ("f_java", "1", _.br_features_java must beEqualTo(1)),
        ("f_dir", "1", _.br_features_director must beEqualTo(1)),
        ("f_qt", "1", _.br_features_quicktime must beEqualTo(1)),
        ("f_realp", "1", _.br_features_realplayer must beEqualTo(1)),
        ("f_wma", "1", _.br_features_windowsmedia must beEqualTo(1)),
        ("f_gears", "1", _.br_features_gears must beEqualTo(1)),
        ("f_ag", "1", _.br_features_silverlight must beEqualTo(1)),
        ("cookie", "1", _.br_cookies must beEqualTo(1)),
        ("res", "42x420", e => (e.dvce_screenwidth must beEqualTo(42)) and (e.dvce_screenheight must beEqualTo(420))),
        ("cd", "mycd", _.br_colordepth must beEqualTo("mycd")),
        ("tz", "mytz", _.os_timezone must beEqualTo("mytz")),
        ("refr", "myrefr", _.page_referrer must beEqualTo("myrefr")),
        ("url", "myurl", _.page_url must beEqualTo("myurl")),
        ("page", "mypage", _.page_title must beEqualTo("mypage")),
        ("cs", "mycs", _.doc_charset must beEqualTo("mycs")),
        ("ds", "42x420", e => (e.doc_width must beEqualTo(42)) and (e.doc_height must beEqualTo(420))),
        ("vp", "42x420", e => (e.br_viewwidth must beEqualTo(42)) and (e.br_viewheight must beEqualTo(420))),
        ("eid", "a741bd4c-2365-4c35-92fa-00fe62d71b8d", _.event_id must beEqualTo("a741bd4c-2365-4c35-92fa-00fe62d71b8d")),
        ("ev_ca", "myval", _.se_category must beEqualTo("myval")),
        ("ev_ac", "myval", _.se_action must beEqualTo("myval")),
        ("ev_la", "myval", _.se_label must beEqualTo("myval")),
        ("ev_pr", "myval", _.se_property must beEqualTo("myval")),
        ("ev_va", "42", _.se_value.toString must beEqualTo("42")),
        ("se_ca", "myval", _.se_category must beEqualTo("myval")),
        ("se_ac", "myval", _.se_action must beEqualTo("myval")),
        ("se_la", "myval", _.se_label must beEqualTo("myval")),
        ("se_pr", "myval", _.se_property must beEqualTo("myval")),
        ("se_va", "42", _.se_value.toString must beEqualTo("42")),
        ("tr_id", "myval", _.tr_orderid must beEqualTo("myval")),
        ("tr_af", "myval", _.tr_affiliation must beEqualTo("myval")),
        ("tr_tt", "42", _.tr_total.toString must beEqualTo("42")),
        ("tr_tx", "42", _.tr_tax.toString must beEqualTo("42")),
        ("tr_sh", "42", _.tr_shipping.toString must beEqualTo("42")),
        ("tr_ci", "mycity", _.tr_city must beEqualTo("mycity")),
        ("tr_st", "mystate", _.tr_state must beEqualTo("mystate")),
        ("tr_co", "myhome", _.tr_country must beEqualTo("myhome")),
        ("ti_id", "myorder", _.ti_orderid must beEqualTo("myorder")),
        ("ti_sk", "mysku", _.ti_sku must beEqualTo("mysku")),
        ("ti_na", "myname", _.ti_name must beEqualTo("myname")),
        ("ti_nm", "myname2", _.ti_name must beEqualTo("myname2")),
        ("ti_ca", "mycat", _.ti_category must beEqualTo("mycat")),
        ("ti_pr", "42", _.ti_price.toString must beEqualTo("42")),
        ("ti_qu", "42", _.ti_quantity must beEqualTo(42)),
        ("pp_mix", "42", _.pp_xoffset_min must beEqualTo(42)),
        ("pp_max", "42", _.pp_xoffset_max must beEqualTo(42)),
        ("pp_miy", "42", _.pp_yoffset_min must beEqualTo(42)),
        ("pp_may", "42", _.pp_yoffset_max must beEqualTo(42)),
        ("tr_cu", "XYZ", _.tr_currency must beEqualTo("XYZ")),
        ("ti_cu", "XYZ", _.ti_currency must beEqualTo("XYZ")),
        ("tnuid", "mytnuid", _.network_userid must beEqualTo("mytnuid"))
      )

      tests.traverse {
        case (rawKey, rawValue, checkFn) =>
          val parameters = Map(
            "e" -> "pp",
            "tv" -> "js-0.13.1",
            "p" -> "web",
            rawKey -> rawValue
          ).toOpt
          val rawEvent = RawEvent(api, parameters, None, source, context)
          val enriched = EnrichmentManager.enrichEvent[IO](
            enrichmentReg,
            client,
            processor,
            timestamp,
            rawEvent,
            AcceptInvalid.featureFlags,
            IO.unit,
            SpecHelpers.registryLookup,
            atomicFieldLimits,
            emitFailed,
            SpecHelpers.DefaultMaxJsonDepth
          )
          enriched map { result =>
            result must beLike {
              case OptionIor.Right(e: EnrichedEvent) =>
                checkFn(e)
            }
          }
      }
    }

    "return a SchemaViolations bad row if the input event contains an invalid context" >> {
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "foo": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              }
            ]
          }
        """
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched map {
        case OptionIor.Left(_: BadRow.SchemaViolations) => ok
        case other => ko(s"[$other] is not a SchemaViolations bad row")
      }
    }

    "return a SchemaViolations bad row if the input unstructured event is invalid" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "unallowedAdditionalField": "foo@bar.org"
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched map {
        case OptionIor.Left(_: BadRow.SchemaViolations) => ok
        case other => ko(s"[$other] is not a SchemaViolations bad row")
      }
    }

    "return a SchemaViolations bad row that contains 1 ValidationError for the atomic field and 1 ValidationError for the unstruct event" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "tr_tt" -> "not number",
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "unallowedAdditionalField": "foo@bar.org"
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Left(
                BadRow.SchemaViolations(
                  _,
                  BadRowFailure.SchemaViolations(_,
                                                 NonEmptyList(FailureDetails.SchemaViolation.IgluError(schemaKey1, clientError1),
                                                              List(FailureDetails.SchemaViolation.IgluError(schemaKey2, clientError2))
                                                 )
                  ),
                  _
                )
              ) =>
            schemaKey1 must beEqualTo(AtomicFields.atomicSchema)
            clientError1.toString must contain("tr_tt")
            clientError1.toString must contain("Cannot be converted to java.math.BigDecimal")
            schemaKey2 must beEqualTo(emailSentSchema)
            clientError2.toString must contain(
              "unallowedAdditionalField: is not defined in the schema and the schema does not allow additional properties"
            )
          case other =>
            ko(s"[$other] is not a SchemaViolations bad row with 2 expected IgluError")
        }
    }

    "return an EnrichmentFailures bad row if one of the enrichment (JS enrichment here) fails" >> {
      val script =
        """
        function process(event) {
          throw "Javascript exception";
          return [ { a: "b" } ];
        }"""
      val jsEnrich = createJsEnrichment(script)
      val enrichmentReg = EnrichmentRegistry[IO](javascriptScript = List(jsEnrich))

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched map {
        case OptionIor.Left(
              BadRow.EnrichmentFailures(
                _,
                BadRowFailure.EnrichmentFailures(
                  _,
                  NonEmptyList(
                    FailureDetails.EnrichmentFailure(
                      _,
                      _: FailureDetails.EnrichmentFailureMessage.Simple
                    ),
                    Nil
                  )
                ),
                _
              )
            ) =>
          ok
        case other => ko(s"[$other] is not an EnrichmentFailures bad row with one EnrichmentFailureMessage.Simple")
      }
    }

    "return a SchemaViolations bad row containing one IgluError if one of the contexts added by the enrichments is invalid" >> {
      val script =
        """
        function process(event) {
          return [ { schema: "iglu:com.acme/email_sent/jsonschema/1-0-0",
                     data: {
                       emailAddress: "hello@world.com",
                       foo: "bar"
                     }
                   } ];
        }"""
      val jsEnrich = createJsEnrichment(script)
      val enrichmentReg = EnrichmentRegistry[IO](javascriptScript = List(jsEnrich))

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched map {
        case OptionIor.Left(
              BadRow.SchemaViolations(
                _,
                BadRowFailure.SchemaViolations(
                  _,
                  NonEmptyList(
                    _: FailureDetails.SchemaViolation.IgluError,
                    Nil
                  )
                ),
                _
              )
            ) =>
          ok
        case other => ko(s"[$other] is not a SchemaViolations bad row with one IgluError")
      }
    }

    // Also check that unstruct_event gets nullified
    "return a SchemaViolations bad row containing one IgluError if JS enrichment sets an invalid unstruct_event" >> {
      val script =
        """
        function process(event) {
          const ue = JSON.parse(event.getUnstruct_event())
          ue.data.data.foo = "bar"
          event.setUnstruct_event(JSON.stringify(ue))
          return []
        }"""
      val jsEnrich = createJsEnrichment(script)
      val enrichmentReg = EnrichmentRegistry[IO](javascriptScript = List(jsEnrich))

      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org"
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched map {
        case OptionIor.Both(
              BadRow.SchemaViolations(
                _,
                BadRowFailure.SchemaViolations(
                  _,
                  NonEmptyList(
                    _: FailureDetails.SchemaViolation.IgluError,
                    Nil
                  )
                ),
                _
              ),
              enrichedEvent
            ) if enrichedEvent.unstruct_event.isEmpty =>
          ok
        case other =>
          ko(s"[$other] is not a SchemaViolations bad row with one IgluError and enriched event with unstruct_event set to None")
      }
    }

    // Also check that faulty context gets removed from the event
    "return a SchemaViolations bad row containing one IgluError if JS enrichment updates one of the contexts to something invalid" >> {
      val script =
        """
        function process(event) {
          const co = JSON.parse(event.getContexts())
          co.data[0].data.foo = "bar"
          event.setContexts(JSON.stringify(co))
          return []
        }"""
      val jsEnrich = createJsEnrichment(script)
      val enrichmentReg = EnrichmentRegistry[IO](javascriptScript = List(jsEnrich))

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              },
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "another@email.com",
                  "emailAddress2": "another2@email.com"
                }
              }
            ]
          }
        """
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched map {
        case OptionIor.Both(
              BadRow.SchemaViolations(
                _,
                BadRowFailure.SchemaViolations(
                  _,
                  NonEmptyList(
                    _: FailureDetails.SchemaViolation.IgluError,
                    Nil
                  )
                ),
                _
              ),
              enrichedEvent
            ) if enrichedEvent.contexts.size == 1 =>
          ok
        case other =>
          ko(s"[$other] is not a SchemaViolations bad row with one IgluError and enriched event with only one context remaining")
      }
    }

    // Also check that unstruct_event gets nullified and that faulty context gets removed from the event
    "return a SchemaViolations bad row containing two IgluErrors if JS enrichment sets unstruct_event and one of the contexts to something invalid" >> {
      val script =
        """
        function process(event) {
          const ue = JSON.parse(event.getUnstruct_event())
          ue.data.data.foo = "bar"
          event.setUnstruct_event(JSON.stringify(ue))
          const co = JSON.parse(event.getContexts())
          co.data[0].data.foo = "bar"
          event.setContexts(JSON.stringify(co))
          return []
        }"""
      val jsEnrich = createJsEnrichment(script)
      val enrichmentReg = EnrichmentRegistry[IO](javascriptScript = List(jsEnrich))

      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              },
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "another@email.com",
                  "emailAddress2": "another2@email.com"
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org"
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched map {
        case OptionIor.Both(
              BadRow.SchemaViolations(
                _,
                BadRowFailure.SchemaViolations(
                  _,
                  NonEmptyList(
                    _: FailureDetails.SchemaViolation.IgluError,
                    List(_: FailureDetails.SchemaViolation.IgluError)
                  )
                ),
                _
              ),
              enrichedEvent
            ) if enrichedEvent.unstruct_event.isEmpty && enrichedEvent.contexts.size == 1 =>
          ok
        case other =>
          ko(
            s"[$other] is not a SchemaViolations bad row with two IgluErrors and enriched event with unstruct_event set to None and only one context remaining"
          )
      }
    }

    "emit an EnrichedEvent if everything goes well" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org"
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(_) => ok
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "emit an EnrichedEvent if a PII value that needs to be hashed is an empty string" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "emailAddress3": ""
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enrichmentReg = EnrichmentRegistry[IO](
        piiPseudonymizer = PiiPseudonymizerEnrichment(
          PiiMutators(
            pojo = Nil,
            unstruct = List(
              PiiPseudonymizerEnrichment.JsonFieldLocator(
                schemaCriterion = SchemaCriterion("com.acme", "email_sent", "jsonschema", 1, 0, 0),
                jsonPath = "$.emailAddress3"
              )
            ),
            contexts = Nil,
            derivedContexts = Nil
          ),
          false,
          PiiStrategyPseudonymize(
            "MD5",
            hashFunction = DigestUtils.sha256Hex(_: Array[Byte]),
            "pepper123"
          ),
          anonymousOnly = false
        ).some
      )
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(_) => ok
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "emit an EnrichedEvent if a PII value that needs to be hashed is null" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/2-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "emailAddress3": null
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enrichmentReg = EnrichmentRegistry[IO](
        piiPseudonymizer = PiiPseudonymizerEnrichment(
          PiiMutators(
            pojo = Nil,
            unstruct = List(
              PiiPseudonymizerEnrichment.JsonFieldLocator(
                schemaCriterion = SchemaCriterion("com.acme", "email_sent", "jsonschema", 1, 0, 0),
                jsonPath = "$.emailAddress3"
              )
            ),
            contexts = Nil,
            derivedContexts = Nil
          ),
          false,
          PiiStrategyPseudonymize(
            "MD5",
            hashFunction = DigestUtils.sha256Hex(_: Array[Byte]),
            "pepper123"
          ),
          anonymousOnly = false
        ).some
      )
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(_) => ok
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "fail to emit an EnrichedEvent if a PII value that needs to be hashed is an empty object" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "emailAddress3": {}
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enrichmentReg = EnrichmentRegistry[IO](
        piiPseudonymizer = PiiPseudonymizerEnrichment(
          PiiMutators(
            pojo = Nil,
            unstruct = List(
              PiiPseudonymizerEnrichment.JsonFieldLocator(
                schemaCriterion = SchemaCriterion("com.acme", "email_sent", "jsonschema", 1, 0, 0),
                jsonPath = "$.emailAddress3"
              )
            ),
            contexts = Nil,
            derivedContexts = Nil
          ),
          false,
          PiiStrategyPseudonymize(
            "MD5",
            hashFunction = DigestUtils.sha256Hex(_: Array[Byte]),
            "pepper123"
          ),
          anonymousOnly = false
        ).some
      )
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Left(_) => ok
        case other => ko(s"[$other] is not a bad row")
      }
    }

    "fail to emit an EnrichedEvent if a context PII value that needs to be hashed is an empty object" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org",
                  "emailAddress3": {}
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org"
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enrichmentReg = EnrichmentRegistry[IO](
        piiPseudonymizer = PiiPseudonymizerEnrichment(
          PiiMutators(
            pojo = Nil,
            unstruct = Nil,
            contexts = List(
              PiiPseudonymizerEnrichment.JsonFieldLocator(
                schemaCriterion = SchemaCriterion("com.acme", "email_sent", "jsonschema", 1, 0, 0),
                jsonPath = "$.emailAddress3"
              )
            ),
            derivedContexts = Nil
          ),
          false,
          PiiStrategyPseudonymize(
            "MD5",
            hashFunction = DigestUtils.sha256Hex(_: Array[Byte]),
            "pepper123"
          ),
          anonymousOnly = false
        ).some
      )
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Left(_) => ok
        case other => ko(s"[$other] is not a bad row")
      }
    }

    "fail to emit an EnrichedEvent if a PII value needs to be hashed in both co and ue and is invalid in one of them" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org",
                  "emailAddress3": {}
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "emailAddress3": ""
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enrichmentReg = EnrichmentRegistry[IO](
        piiPseudonymizer = PiiPseudonymizerEnrichment(
          PiiMutators(
            pojo = Nil,
            unstruct = List(
              PiiPseudonymizerEnrichment.JsonFieldLocator(
                schemaCriterion = SchemaCriterion("com.acme", "email_sent", "jsonschema", 1, 0, 0),
                jsonPath = "$.emailAddress3"
              )
            ),
            contexts = List(
              PiiPseudonymizerEnrichment.JsonFieldLocator(
                schemaCriterion = SchemaCriterion("com.acme", "email_sent", "jsonschema", 1, 0, 0),
                jsonPath = "$.emailAddress3"
              )
            ),
            derivedContexts = Nil
          ),
          false,
          PiiStrategyPseudonymize(
            "MD5",
            hashFunction = DigestUtils.sha256Hex(_: Array[Byte]),
            "pepper123"
          ),
          anonymousOnly = false
        ).some
      )
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Left(_) => ok
        case other => ko(s"[$other] is not a bad row")
      }
    }

    "emit an EnrichedEvent for valid integer fields" >> {
      val integers = List("42", "-42", "null")
      val fields = List("tid", "vid", "ti_qu", "pp_mix", "pp_max", "pp_miy", "pp_may")

      integers
        .flatTraverse { integer =>
          fields.traverse { field =>
            val parameters = Map(
              "e" -> "ue",
              "tv" -> "js-0.13.1",
              "p" -> "web",
              field -> integer
            ).toOpt
            val rawEvent = RawEvent(api, parameters, None, source, context)
            val enriched = EnrichmentManager.enrichEvent[IO](
              enrichmentReg,
              client,
              processor,
              timestamp,
              rawEvent,
              AcceptInvalid.featureFlags,
              IO.unit,
              SpecHelpers.registryLookup,
              atomicFieldLimits,
              emitFailed,
              SpecHelpers.DefaultMaxJsonDepth
            )
            enriched.map {
              case OptionIor.Right(_) => ok
              case other => ko(s"[$other] is not an enriched event")
            }
          }
        }
    }

    "emit an EnrichedEvent for valid decimal fields" >> {
      val decimals = List("42", "42.5", "null")
      val fields = List("ev_va", "se_va", "tr_tt", "tr_tx", "tr_sh", "ti_pr")

      decimals
        .flatTraverse { decimal =>
          fields.traverse { field =>
            val parameters = Map(
              "e" -> "ue",
              "tv" -> "js-0.13.1",
              "p" -> "web",
              field -> decimal
            ).toOpt
            val rawEvent = RawEvent(api, parameters, None, source, context)
            val enriched = EnrichmentManager.enrichEvent[IO](
              enrichmentReg,
              client,
              processor,
              timestamp,
              rawEvent,
              AcceptInvalid.featureFlags,
              IO.unit,
              SpecHelpers.registryLookup,
              atomicFieldLimits,
              emitFailed,
              SpecHelpers.DefaultMaxJsonDepth
            )
            enriched.map {
              case OptionIor.Right(_) => ok
              case other => ko(s"[$other] is not an enriched event")
            }
          }
        }
    }

    "create an EnrichedEvent with correct BigDecimal field values" >> {
      val decimals = List(
        // input, expected
        ("42", "42"),
        ("42.5", "42.5"),
        ("137777104559", "137777104559"),
        ("-137777104559", "-137777104559"),
        ("1E7", "10000000"),
        ("1.2E9", "1200000000"),
        ("0.000001", "0.000001"),
        ("0.0000001", "1E-7") // unavoidable consequence, due to BigDecimal internal representation
      )

      decimals
        .traverse {
          case (input, expected) =>
            val parameters = Map(
              "e" -> "ue",
              "tv" -> "js-0.13.1",
              "p" -> "web",
              "ev_va" -> input
            ).toOpt
            val rawEvent = RawEvent(api, parameters, None, source, context)
            val enriched = EnrichmentManager.enrichEvent[IO](
              enrichmentReg,
              client,
              processor,
              timestamp,
              rawEvent,
              AcceptInvalid.featureFlags,
              IO.unit,
              SpecHelpers.registryLookup,
              atomicFieldLimits,
              emitFailed,
              SpecHelpers.DefaultMaxJsonDepth
            )
            enriched.map {
              case OptionIor.Right(enriched) => enriched.se_value.toString must_== expected
              case other => ko(s"[$other] is not an enriched event")
            }
        }
    }

    "have a preference of 'ua' query string parameter over user agent of HTTP header" >> {
      val qs_ua = "Mozilla/5.0 (X11; Linux x86_64; rv:75.0) Gecko/20100101 Firefox/75.0"
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "ua" -> qs_ua,
        "p" -> "web"
      ).toOpt
      val contextWithUa = context.copy(useragent = Some("header-useragent"))
      val rawEvent = RawEvent(api, parameters, None, source, contextWithUa)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(enriched) =>
          enriched.useragent must_== qs_ua
          enriched.getDerived_contexts() must contain("\"agentName\":\"Firefox\"")
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "use user agent of HTTP header if 'ua' query string parameter is not set" >> {
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      val contextWithUa = context.copy(useragent = Some("header-useragent"))
      val rawEvent = RawEvent(api, parameters, None, source, contextWithUa)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(enriched) => enriched.useragent must_== "header-useragent"
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "accept user agent of HTTP header when it is not URL decodable" >> {
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      val ua = "Mozilla/5.0 (X11; Linux x86_64; rv:75.0) Gecko/20100101 %1$s/%2$s Firefox/75.0"
      val contextWithUa = context.copy(useragent = Some(ua))
      val rawEvent = RawEvent(api, parameters, None, source, contextWithUa)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(enriched) => enriched.useragent must_== ua
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "accept 'ua' in query string when it is not URL decodable" >> {
      val qs_ua = "Mozilla/5.0 (X11; Linux x86_64; rv:75.0) Gecko/20100101 %1$s/%2$s Firefox/75.0"
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "ua" -> qs_ua,
        "p" -> "web"
      ).toOpt
      val contextWithUa = context.copy(useragent = Some("header-useragent"))
      val rawEvent = RawEvent(api, parameters, None, source, contextWithUa)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(enriched) =>
          enriched.useragent must_== qs_ua
          enriched.getDerived_contexts() must contain("\"agentName\":\"%1$S\"")
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "pass derived contexts generated by previous enrichments to the JavaScript enrichment" >> {
      val script =
        """
        function process(event) {
          var derivedContexts = JSON.parse(event.getDerived_contexts());
          var firstHeaderValue = derivedContexts.data[0].data.value;
          event.setApp_id(firstHeaderValue);
          return [];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = List(createJsEnrichment(script)),
        httpHeaderExtractor = Some(HttpHeaderExtractorEnrichment(".*".r))
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      val headerContext = context.copy(headers = List("X-Tract-Me: moo"))
      val rawEvent = RawEvent(api, parameters, None, source, headerContext)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(enriched) => enriched.app_id must_== "moo"
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "allow JS enrichment to read geo_city set by IP lookups (proving JS runs after IP lookups)" >> {
      val script =
        """
        function process(event) {
          event.setApp_id(event.getGeo_city() || "EMPTY")
          return []
        }"""
      val jsEnrich = createJsEnrichment(script)
      val ipLookupsConf = IpLookupsEnrichment
        .parse(
          json"""{
            "name": "ip_lookups",
            "vendor": "com.snowplowanalytics.snowplow",
            "enabled": true,
            "parameters": {
              "geo": {
                "database": "GeoIP2-City-Test.mmdb",
                "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
              }
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow",
            "ip_lookups",
            "jsonschema",
            SchemaVer.Full(2, 0, 0)
          ),
          localMode = true
        )
        .toOption
        .get

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      // 175.16.199.0 resolves to city "Changchun" in GeoIP2-City-Test.mmdb
      val contextWithKnownIp = context.copy(ipAddress = "175.16.199.0".some)
      val rawEvent = RawEvent(api, parameters, None, source, contextWithKnownIp)
      for {
        ipLookup <- ipLookupsConf.enrichment[IO]
        regWithIpAndJs = EnrichmentRegistry[IO](
                           ipLookups = Some(ipLookup),
                           javascriptScript = List(jsEnrich)
                         )
        result <- EnrichmentManager.enrichEvent[IO](
                    regWithIpAndJs,
                    client,
                    processor,
                    timestamp,
                    rawEvent,
                    AcceptInvalid.featureFlags,
                    IO.unit,
                    SpecHelpers.registryLookup,
                    atomicFieldLimits,
                    emitFailed,
                    SpecHelpers.DefaultMaxJsonDepth
                  )
      } yield result must beLike {
        case OptionIor.Right(e) =>
          e.app_id must beEqualTo("Changchun")
      }
    }

    "run multiple JavaScript enrichments" >> {
      val script1 =
        """
        function process(event) {
          event.setApp_id("test_app_id");
          return [];
        }"""

      val script2 =
        """
        function process(event) {
          event.setPlatform("test_platform");
          return [];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = List(
          createJsEnrichment(script1),
          createJsEnrichment(script2)
        )
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Right(enriched) =>
          enriched.app_id must_== "test_app_id"
          enriched.platform must_== "test_platform"
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "emit an EnrichedEvent with superseded schemas" >> {
      val expectedContexts = jparse(
        """
        {
          "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-1",
          "data": [
            {
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org"
              }
            },
            {
              "schema":"iglu:com.acme/superseding_example/jsonschema/1-0-1",
              "data": {
                "field_a": "value_a",
                "field_b": "value_b"
              }
            },
            {
              "schema":"iglu:com.acme/superseding_example/jsonschema/1-0-1",
              "data": {
                "field_a": "value_a",
                "field_b": "value_b",
                "field_d": "value_d"
              }
            },
            {
              "schema":"iglu:com.acme/superseding_example/jsonschema/1-0-1",
              "data": {
                "field_a": "value_a",
                "field_b": "value_b",
                "field_c": "value_c",
                "field_d": "value_d"
              }
            }
          ]
        }
        """
      ).toOption.get
      val expectedDerivedContexts = jparse(
        """
        {
          "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-1",
          "data": [
            {
              "schema":"iglu:com.snowplowanalytics.iglu/validation_info/jsonschema/1-0-0",
              "data":{
                "originalSchema":"iglu:com.acme/superseding_example/jsonschema/2-0-0",
                "validatedWith":"2-0-1"
              }
            },
            {
              "schema":"iglu:com.snowplowanalytics.iglu/validation_info/jsonschema/1-0-0",
              "data":{
                "originalSchema":"iglu:com.acme/superseding_example/jsonschema/1-0-0",
                "validatedWith":"1-0-1"
              }
            }
          ]
        }
        """
      ).toOption.get
      val expectedUnstructEvent = jparse(
        """
        {
          "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
          "data":{
            "schema":"iglu:com.acme/superseding_example/jsonschema/2-0-1",
            "data": {
              "field_e": "value_e",
              "field_f": "value_f",
              "field_g": "value_g"
            }
          }
        }
        """
      ).toOption.get
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          """
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data": {
                  "emailAddress": "hello@world.com",
                  "emailAddress2": "foo@bar.org"
                }
              },
              {
                "schema":"iglu:com.acme/superseding_example/jsonschema/1-0-0",
                "data": {
                  "field_a": "value_a",
                  "field_b": "value_b"
                }
              },
              {
                "schema":"iglu:com.acme/superseding_example/jsonschema/1-0-0",
                "data": {
                  "field_a": "value_a",
                  "field_b": "value_b",
                  "field_d": "value_d"
                }
              },
              {
                "schema":"iglu:com.acme/superseding_example/jsonschema/1-0-1",
                "data": {
                  "field_a": "value_a",
                  "field_b": "value_b",
                  "field_c": "value_c",
                  "field_d": "value_d"
                }
              }
            ]
          }
        """,
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/superseding_example/jsonschema/2-0-0",
              "data": {
                "field_e": "value_e",
                "field_f": "value_f",
                "field_g": "value_g"
              }
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg.copy(yauaa = None),
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed,
        SpecHelpers.DefaultMaxJsonDepth
      )

      enriched.map {
        case OptionIor.Right(enriched) =>
          val p = EnrichedEvent.toPartiallyEnrichedEvent(enriched)
          val contextsJson = jparse(p.contexts.get).toOption.get
          val derivedContextsJson = jparse(p.derived_contexts.get).toOption.get
          val ueJson = jparse(p.unstruct_event.get).toOption.get
          (contextsJson must beEqualTo(expectedContexts)) and
            (derivedContextsJson must beEqualTo(expectedDerivedContexts)) and
            (ueJson must beEqualTo(expectedUnstructEvent))
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "remove the invalid unstructured event and enrich the event if emitFailed is set to true" >> {
      val script =
        s"""
        function process(event) {
          return [ ${emailSent} ];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = List(
          createJsEnrichment(script)
        )
      )
      val invalidUeData =
        """{
             "emailAddress": "hello@world.com",
             "emailAddress2": "foo@bar.org",
             "unallowedAdditionalField": "foo@bar.org"
           }"""
      val invalidUe =
        s"""{
             "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
             "data": $invalidUeData
           }"""

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          s"""
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              $clientSession
            ]
          }
        """,
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":$invalidUe
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      def expectedDerivedContexts(enriched: EnrichedEvent): Boolean = {
        val emailSentSDJ = SelfDescribingData.parse[Json](jparse(emailSent).toOption.get).toOption.get
        enriched.derived_contexts match {
          case List(SelfDescribingData(Failure.`failureSchemaKey`, feJson), `emailSentSDJ`)
              if feJson.field("failureType") === "ValidationError".asJson &&
                feJson.field("errors") === Json.arr(
                  Json.obj(
                    "message" := "$.unallowedAdditionalField: is not defined in the schema and the schema does not allow additional properties",
                    "source" := "unstruct",
                    "path" := "$",
                    "keyword" := "additionalProperties",
                    "targets" := List("unallowedAdditionalField")
                  )
                ) &&
                feJson.field("schema") === emailSentSchema.asJson &&
                feJson.field("data") === jparse(invalidUeData).toOption.get =>
            true
          case _ => false
        }
      }

      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )

      enriched.map {
        case OptionIor.Both(_: BadRow.SchemaViolations, enriched)
            if enriched.unstruct_event.isEmpty &&
              enriched.contexts.map(_.schema) === List(clientSessionSchema) &&
              expectedDerivedContexts(enriched) =>
          ok
        case other => ko(s"[$other] is not a SchemaViolations bad row and an enriched event without the unstructured event")
      }
    }

    "set event schema fields on the enriched event when the unstruct event data fails validation and emitFailed is true" >> {
      val invalidUeData =
        """{
             "emailAddress": "hello@world.com",
             "emailAddress2": "foo@bar.org",
             "unallowedAdditionalField": "foo@bar.org"
           }"""
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": $invalidUeData
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed = true,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Both(_, enriched) =>
            enriched.event_vendor must beEqualTo("com.acme")
            enriched.event_name must beEqualTo("email_sent")
            enriched.event_format must beEqualTo("jsonschema")
            enriched.event_version must beEqualTo("1-0-0")
          case other =>
            ko(s"[$other] is not a Both with an enriched event")
        }
    }

    "set event_version to the superseding schema version when unstruct event data fails validation against a superseded schema and emitFailed is true" >> {
      val invalidSupersedingExampleData =
        """{
             "field_a": "value_a"
           }"""
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/superseding_example/jsonschema/1-0-0",
              "data": $invalidSupersedingExampleData
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed = true,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Both(_, enriched) =>
            enriched.event_vendor must beEqualTo("com.acme")
            enriched.event_name must beEqualTo("superseding_example")
            enriched.event_format must beEqualTo("jsonschema")
            enriched.event_version must beEqualTo("1-0-1")
          case other =>
            ko(s"[$other] is not a Both with an enriched event")
        }
    }

    "leave event schema fields unset when the unstruct event schema cannot be resolved and emitFailed is true" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.snowplowanalytics.snowplow/foo/jsonschema/1-0-0",
              "data": {}
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed = true,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Both(_, enriched) =>
            Option(enriched.event_vendor) must beNone
            Option(enriched.event_name) must beNone
            Option(enriched.event_format) must beNone
            Option(enriched.event_version) must beNone
          case other =>
            ko(s"[$other] is not a Both with an enriched event")
        }
    }

    "remove the invalid context and enrich the event if emitFailed is set to true" >> {
      val script =
        s"""
        function process(event) {
          return [ ${emailSent} ];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = List(
          createJsEnrichment(script)
        )
      )
      val invalidContextData =
        """{
            "foo": "hello@world.com",
            "emailAddress2": "foo@bar.org"
          }"""
      val invalidContext =
        s"""{
            "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
            "data": $invalidContextData
          }"""

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          s"""
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [$invalidContext]
          }
        """,
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data": $clientSession
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      def expectedDerivedContexts(enriched: EnrichedEvent): Boolean = {
        val emailSentSDJ = SelfDescribingData.parse[Json](jparse(emailSent).toOption.get).toOption.get
        enriched.derived_contexts match {
          case List(SelfDescribingData(Failure.`failureSchemaKey`, feJson), `emailSentSDJ`)
              if feJson.field("failureType") === "ValidationError".asJson &&
                feJson
                  .field("errors")
                  .hasElementsInAnyOrder(
                    Json.obj(
                      "message" := "$.foo: is not defined in the schema and the schema does not allow additional properties",
                      "source" := "contexts",
                      "path" := "$",
                      "keyword" := "additionalProperties",
                      "targets" := List("foo")
                    ),
                    Json.obj(
                      "message" := "$.emailAddress: is missing but it is required",
                      "source" := "contexts",
                      "path" := "$",
                      "keyword" := "required",
                      "targets" := List("emailAddress")
                    )
                  ) &&
                feJson.field("schema") === emailSentSchema.asJson &&
                feJson.field("data") === jparse(invalidContextData).toOption.get =>
            true
          case _ => false
        }
      }

      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Both(_: BadRow.SchemaViolations, enriched)
            if enriched.contexts.isEmpty &&
              enriched.unstruct_event.map(_.schema) === Some(clientSessionSchema) &&
              expectedDerivedContexts(enriched) =>
          ok
        case other => ko(s"[$other] is not a SchemaViolations bad row and an enriched event with no input contexts")
      }
    }

    "remove one invalid context (out of 2) and enrich the event if emitFailed is set to true" >> {
      val script =
        s"""
        function process(event) {
          return [ ${emailSent} ];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = List(
          createJsEnrichment(script)
        )
      )
      val invalidContextData =
        """
          {
            "foo": "hello@world.com",
            "emailAddress2": "foo@bar.org"
          }"""
      val invalidContext =
        s"""
          {
            "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
            "data": $invalidContextData
          }"""

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          s"""
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              $invalidContext,
              $clientSession
            ]
          }
        """,
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data": $clientSession
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      def expectedDerivedContexts(enriched: EnrichedEvent): Boolean = {
        val emailSentSDJ = SelfDescribingData.parse[Json](jparse(emailSent).toOption.get).toOption.get
        enriched.derived_contexts match {
          case List(SelfDescribingData(Failure.`failureSchemaKey`, feJson), `emailSentSDJ`)
              if feJson.field("failureType") === "ValidationError".asJson &&
                feJson
                  .field("errors")
                  .hasElementsInAnyOrder(
                    Json.obj(
                      "message" := "$.foo: is not defined in the schema and the schema does not allow additional properties",
                      "source" := "contexts",
                      "path" := "$",
                      "keyword" := "additionalProperties",
                      "targets" := List("foo")
                    ),
                    Json.obj(
                      "message" := "$.emailAddress: is missing but it is required",
                      "source" := "contexts",
                      "path" := "$",
                      "keyword" := "required",
                      "targets" := List("emailAddress")
                    )
                  ) &&
                feJson.field("schema") === emailSentSchema.asJson &&
                feJson.field("data") === jparse(invalidContextData).toOption.get =>
            true
          case _ => false
        }
      }

      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Both(_: BadRow.SchemaViolations, enriched)
            if enriched.unstruct_event.map(_.schema) === Some(clientSessionSchema) &&
              enriched.contexts.map(_.schema) === List(clientSessionSchema) &&
              expectedDerivedContexts(enriched) =>
          ok
        case other => ko(s"[$other] is not a SchemaViolations bad row and an enriched event with 1 input context")
      }
    }

    "remove only the context holding a number outside the range of a 64-bit float, and stringify it in the failure entity, if emitFailed is set to true" >> {
      val outOfRangeContext =
        """
          {
            "schema": "iglu:com.test/all_possible_types/jsonschema/1-0-0",
            "data": {"myString": "Ünïcödé 🚀", "myDouble": 1e400, "myArray": [1, 5e-324]}
          }"""
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          s"""
          {
            "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data": [
              $outOfRangeContext,
              $clientSession
            ]
          }
        """
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val expectedFailureData = json"""{"myString": "Ünïcödé 🚀", "myDouble": "1e400", "myArray": [1, "5e-324"]}"""
      def isExpectedFailure(sdj: SelfDescribingData[Json]): Boolean =
        sdj.schema == Failure.failureSchemaKey &&
          sdj.data.field("schema") === allPossibleTypesSchema.asJson &&
          sdj.data.field("data") === expectedFailureData &&
          sdj.data
            .field("errors")
            .asArray
            .exists(
              _.map(_.field("message")) === Vector(
                "Number 1e400 cannot be represented as a 64-bit floating point number".asJson
              )
            )

      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed = true,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Both(_: BadRow.SchemaViolations, enriched)
              if enriched.contexts.map(_.schema) === List(clientSessionSchema) &&
                enriched.derived_contexts.count(isExpectedFailure) === 1 =>
            ok
          case other => ko(s"[$other] is not a SchemaViolations bad row and an enriched event with 1 input context")
        }
    }

    "set event schema fields on the enriched event when the unstruct event holds a number outside the range of a 64-bit float and emitFailed is true" >> {
      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.test/all_possible_types/jsonschema/1-0-0",
              "data": {"myString": "Ünïcödé 🚀", "myDouble": -5e-324}
            }
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed = true,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Both(_: BadRow.SchemaViolations, enriched) =>
            (enriched.unstruct_event must beNone) and
              (enriched.event_vendor must beEqualTo("com.test")) and
              (enriched.event_name must beEqualTo("all_possible_types")) and
              (enriched.event_format must beEqualTo("jsonschema")) and
              (enriched.event_version must beEqualTo("1-0-0"))
          case other =>
            ko(s"[$other] is not a SchemaViolations bad row and an enriched event")
        }
    }

    "return the enriched event after an enrichment exception if emitFailed is set to true" >> {
      val script =
        s"""
        function process(event) {
          throw "Javascript exception";
          return [ $emailSent ];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        yauaa = Some(YauaaEnrichment(None)),
        javascriptScript = List(
          createJsEnrichment(script)
        )
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data": $clientSession
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      def expectedDerivedContexts(enriched: EnrichedEvent): Boolean =
        enriched.derived_contexts match {
          case List(
                SelfDescribingData(Failure.`failureSchemaKey`, feJson),
                SelfDescribingData(SchemaKey("nl.basjes", "yauaa_context", "jsonschema", _), _)
              )
              if feJson.field("failureType") === "EnrichmentError: Javascript enrichment".asJson &&
                feJson.field("errors") === Json.arr(
                  Json.obj(
                    "message" := "Error during execution of JavaScript function: [Javascript exception in <eval> at line number 3 at column number 10]"
                  )
                ) &&
                feJson.field("schema") === JavascriptScriptEnrichment.supportedSchema.copy(addition = 0.some).asString.asJson &&
                feJson.field("data") === Json.Null =>
            true
          case _ => false
        }

      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Both(_: BadRow.EnrichmentFailures, enriched)
            if enriched.unstruct_event.map(_.schema) === Some(clientSessionSchema) &&
              expectedDerivedContexts(enriched) =>
          ok
        case other => ko(s"[$other] is not an EnrichmentFailures bad row and an enriched event")
      }
    }

    "return a SchemaViolations bad row in the Left in case of both a schema violation and an enrichment failure if emitFailed is set to true" >> {
      val script =
        s"""
        function process(event) {
          throw "Javascript exception";
          return [ $emailSent ];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = List(
          createJsEnrichment(script)
        )
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "tr_tt" -> "foo",
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data": $clientSession
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      def expectedDerivedContexts(enriched: EnrichedEvent): Boolean =
        enriched.derived_contexts match {
          case List(
                SelfDescribingData(Failure.`failureSchemaKey`, validationError),
                SelfDescribingData(Failure.`failureSchemaKey`, enrichmentError)
              )
              if validationError.field("failureType") === "ValidationError".asJson &&
                validationError.field("errors") === Json.arr(
                  Json.obj(
                    "message" := "Cannot be converted to java.math.BigDecimal. Error : Character f is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark.",
                    "source" := AtomicError.source,
                    "path" := "tr_tt",
                    "keyword" := AtomicError.keywordParse,
                    "targets" := Json.arr()
                  )
                ) &&
                validationError.field("schema") === AtomicFields.atomicSchema.asJson &&
                validationError.field("data") === Json.obj("tr_tt" := "foo") &&
                enrichmentError.field("failureType") === "EnrichmentError: Javascript enrichment".asJson &&
                enrichmentError.field("errors") === Json.arr(
                  Json.obj(
                    "message" := "Error during execution of JavaScript function: [Javascript exception in <eval> at line number 3 at column number 10]"
                  )
                ) &&
                enrichmentError.field("schema") === JavascriptScriptEnrichment.supportedSchema.copy(addition = 0.some).asString.asJson &&
                enrichmentError.field("data") === Json.Null =>
            true
          case _ => false
        }

      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Both(_: BadRow.SchemaViolations, enriched) if expectedDerivedContexts(enriched) => ok
        case other => ko(s"[$other] doesn't have a SchemaViolations bad row in the Left")
      }
    }

    "remove an invalid enrichment context and return the enriched event if emitFailed is set to true" >> {
      val invalidContextData =
        """
          {
            "foo": "hello@world.com",
            "emailAddress2": "foo@bar.org"
          }"""
      val invalidContext =
        s"""
          {
            "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
            "data": $invalidContextData
          }"""
      val script =
        s"""
        function process(event) {
          return [
            $invalidContext
          ];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        yauaa = Some(YauaaEnrichment(None)),
        javascriptScript = List(
          createJsEnrichment(script)
        )
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data": $clientSession
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      def expectedDerivedContexts(enriched: EnrichedEvent): Boolean =
        enriched.derived_contexts match {
          case List(
                SelfDescribingData(Failure.`failureSchemaKey`, feJson),
                SelfDescribingData(SchemaKey("nl.basjes", "yauaa_context", "jsonschema", _), _)
              )
              if feJson.field("failureType") === "ValidationError".asJson &&
                feJson
                  .field("errors")
                  .hasElementsInAnyOrder(
                    Json.obj(
                      "message" := "$.foo: is not defined in the schema and the schema does not allow additional properties",
                      "source" := "derived_contexts",
                      "path" := "$",
                      "keyword" := "additionalProperties",
                      "targets" := List("foo")
                    ),
                    Json.obj(
                      "message" := "$.emailAddress: is missing but it is required",
                      "source" := "derived_contexts",
                      "path" := "$",
                      "keyword" := "required",
                      "targets" := List("emailAddress")
                    )
                  ) &&
                feJson.field("schema") === emailSentSchema.asJson &&
                feJson.field("data") === jparse(invalidContextData).toOption.get =>
            true
          case _ => false
        }

      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      enriched.map {
        case OptionIor.Both(_: BadRow.SchemaViolations, enriched)
            if enriched.unstruct_event.map(_.schema) === Some(clientSessionSchema) &&
              expectedDerivedContexts(enriched) =>
          ok
        case other => ko(s"[$other] is not a SchemaViolations bad row and an enriched event without the faulty enrichment context")
      }
    }

    "return a bad row that contains validation errors only from ue if there is validation error in both ue and derived contexts when emitFailed is set to true" >> {
      val invalidContext =
        """
          {
            "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
            "data": {
              "foo": "hello@world.com",
              "emailAddress2": "foo@bar.org"
            }
          }"""
      val invalidUe =
        """{
             "schema":"iglu:com.snowplowanalytics.snowplow/client_session/jsonschema/1-0-1",
             "data": {
               "unallowedAdditionalField": "foo@bar.org"
             }
           }"""
      val script =
        s"""
        function process(event) {
          return [
            $invalidContext
          ];
        }"""
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = List(
          createJsEnrichment(script)
        )
      )
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          s"""
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data": $invalidUe
          }"""
      ).toOpt
      val rawEvent = RawEvent(api, parameters, None, source, context)
      val enriched = EnrichmentManager.enrichEvent[IO](
        enrichmentReg,
        client,
        processor,
        timestamp,
        rawEvent,
        AcceptInvalid.featureFlags,
        IO.unit,
        SpecHelpers.registryLookup,
        atomicFieldLimits,
        emitFailed = true,
        SpecHelpers.DefaultMaxJsonDepth
      )
      def expectedDerivedContexts(enriched: EnrichedEvent): Boolean =
        enriched.derived_contexts.count(_.schema === Failure.failureSchemaKey) === 2

      def expectedBadRow(badRow: BadRow): Boolean =
        badRow match {
          case BadRow.SchemaViolations(
                _,
                BadRowFailure.SchemaViolations(
                  _,
                  NonEmptyList(FailureDetails.SchemaViolation.IgluError(`clientSessionSchema`, _), Nil)
                ),
                _
              ) =>
            true
          case _ => false
        }

      enriched.map {
        case OptionIor.Both(badRow, enriched)
            if enriched.unstruct_event.isEmpty &&
              expectedDerivedContexts(enriched) &&
              expectedBadRow(badRow) =>
          ok
        case other => ko(s"[$other] is not expected one")
      }
    }
  }

  "getCrossDomain" should {
    val schemaKey = SchemaKey(
      CrossNavigationEnrichment.supportedSchema.vendor,
      CrossNavigationEnrichment.supportedSchema.name,
      CrossNavigationEnrichment.supportedSchema.format,
      SchemaVer.Full(1, 0, 0)
    )

    "do nothing if none query string parameters - crossNavigation enabled" >> {
      val crossNavigationEnabled = Some(new CrossNavigationEnrichment(schemaKey))
      val qsMap: Option[QueryStringParameters] = None
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationEnabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beNone) and
                (p.refr_dvce_tstamp must beNone) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEmpty)
          }
        )
    }

    "do nothing if none query string parameters - crossNavigation disabled" >> {
      val crossNavigationDisabled = None
      val qsMap: Option[QueryStringParameters] = None
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationDisabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beNone) and
                (p.refr_dvce_tstamp must beNone) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEmpty)
          }
        )
    }

    "do nothing if _sp is empty - crossNavigation enabled" >> {
      val crossNavigationEnabled = Some(new CrossNavigationEnrichment(schemaKey))
      val qsMap: Option[QueryStringParameters] = Some(List(("_sp" -> Some(""))))
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationEnabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beNone) and
                (p.refr_dvce_tstamp must beNone) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEmpty)
          }
        )
    }

    "do nothing if _sp is empty - crossNavigation disabled" >> {
      val crossNavigationDisabled = None
      val qsMap: Option[QueryStringParameters] = Some(List(("_sp" -> Some(""))))
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationDisabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beNone) and
                (p.refr_dvce_tstamp must beNone) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEmpty)
          }
        )
    }

    "add atomic props and ctx with original _sp format and cross navigation enabled" >> {
      val crossNavigationEnabled = Some(new CrossNavigationEnrichment(schemaKey))
      val qsMap: Option[QueryStringParameters] = Some(
        List(
          ("_sp" -> Some("abc.1697175843762"))
        )
      )
      val expectedRefrDuid = Some("abc")
      val expectedRefrTstamp = Some("2023-10-13 05:44:03.762")
      val expectedCtx: List[SelfDescribingData[Json]] = List(
        SelfDescribingData(
          CrossNavigationEnrichment.outputSchema,
          Map(
            "domain_user_id" -> Some("abc"),
            "timestamp" -> Some("2023-10-13T05:44:03.762Z"),
            "session_id" -> None,
            "user_id" -> None,
            "source_id" -> None,
            "source_platform" -> None,
            "reason" -> None
          ).asJson
        )
      )
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationEnabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beEqualTo(expectedRefrDuid)) and
                (p.refr_dvce_tstamp must beEqualTo(expectedRefrTstamp)) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEqualTo(expectedCtx))
          }
        )
    }

    "add atomic props but no ctx with original _sp format and cross navigation disabled" >> {
      val crossNavigationDisabled = None
      val qsMap: Option[QueryStringParameters] = Some(
        List(
          ("_sp" -> Some("abc.1697175843762"))
        )
      )
      val expectedRefrDuid = Some("abc")
      val expectedRefrTstamp = Some("2023-10-13 05:44:03.762")
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationDisabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beEqualTo(expectedRefrDuid)) and
                (p.refr_dvce_tstamp must beEqualTo(expectedRefrTstamp)) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEmpty)
          }
        )
    }

    "add atomic props and ctx with extended _sp format and cross navigation enabled" >> {
      val crossNavigationEnabled = Some(new CrossNavigationEnrichment(schemaKey))
      val qsMap: Option[QueryStringParameters] = Some(
        List(
          ("_sp" -> Some("abc.1697175843762.176ff68a-4769-4566-ad0e-3792c1c8148f.dGVzdGVy.c29tZVNvdXJjZUlk.web.dGVzdGluZ19yZWFzb24"))
        )
      )
      val expectedRefrDuid = Some("abc")
      val expectedRefrTstamp = Some("2023-10-13 05:44:03.762")
      val expectedCtx: List[SelfDescribingData[Json]] = List(
        SelfDescribingData(
          CrossNavigationEnrichment.outputSchema,
          Map(
            "domain_user_id" -> Some("abc"),
            "timestamp" -> Some("2023-10-13T05:44:03.762Z"),
            "session_id" -> Some("176ff68a-4769-4566-ad0e-3792c1c8148f"),
            "user_id" -> Some("tester"),
            "source_id" -> Some("someSourceId"),
            "source_platform" -> Some("web"),
            "reason" -> Some("testing_reason")
          ).asJson
        )
      )
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationEnabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beEqualTo(expectedRefrDuid)) and
                (p.refr_dvce_tstamp must beEqualTo(expectedRefrTstamp)) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEqualTo(expectedCtx))
          }
        )
    }

    "add atomic props but no ctx with extended _sp format and cross navigation disabled" >> {
      val crossNavigationDisabled = None
      val qsMap: Option[QueryStringParameters] = Some(
        List(
          ("_sp" -> Some("abc.1697175843762.176ff68a-4769-4566-ad0e-3792c1c8148f.dGVzdGVy.c29tZVNvdXJjZUlk.web.dGVzdGluZ19yZWFzb24"))
        )
      )
      val expectedRefrDuid = Some("abc")
      val expectedRefrTstamp = Some("2023-10-13 05:44:03.762")
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationDisabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              val p = EnrichedEvent.toPartiallyEnrichedEvent(acc.event)
              (p.refr_domain_userid must beEqualTo(expectedRefrDuid)) and
                (p.refr_dvce_tstamp must beEqualTo(expectedRefrTstamp)) and
                (acc.errors must beEmpty) and
                (acc.contexts must beEmpty)
          }
        )
    }

    "error with info if parsing failed and cross navigation is enabled" >> {
      val crossNavigationEnabled = Some(new CrossNavigationEnrichment(schemaKey))
      // causing a parsing failure by providing invalid tstamp
      val qsMap: Option[QueryStringParameters] = Some(
        List(
          ("_sp" -> Some("abc.some_invalid_timestamp_value"))
        )
      )
      val input = new EnrichedEvent()
      val expectedFail = FailureDetails.EnrichmentFailure(
        FailureDetails
          .EnrichmentInformation(
            schemaKey,
            "cross-navigation"
          )
          .some,
        FailureDetails.EnrichmentFailureMessage.InputData(
          "sp_dtm",
          "some_invalid_timestamp_value".some,
          "Not in the expected format: ms since epoch"
        )
      )
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationEnabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              (acc.errors must not beEmpty) and
                (acc.errors must beEqualTo(List(expectedFail))) and
                (acc.contexts must beEmpty)
          }
        )
    }

    "error without info if parsing failed and cross navigation is disabled" >> {
      val crossNavigationDisabled = None
      // causing a parsing failure by providing invalid tstamp
      val qsMap: Option[QueryStringParameters] = Some(
        List(
          ("_sp" -> Some("abc.some_invalid_timestamp_value"))
        )
      )
      val input = new EnrichedEvent()
      val expectedFail = FailureDetails.EnrichmentFailure(
        None,
        FailureDetails.EnrichmentFailureMessage.InputData(
          "sp_dtm",
          "some_invalid_timestamp_value".some,
          "Not in the expected format: ms since epoch"
        )
      )
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCrossDomain[IO](
          qsMap,
          crossNavigationDisabled
        )
        .runS(inputState)
        .map(
          _ must beLike {
            case acc: EnrichmentManager.Accumulation.Enriched =>
              (acc.errors must not beEmpty) and
                (acc.errors must beEqualTo(List(expectedFail))) and
                (acc.contexts must beEmpty)
          }
        )
    }
  }

  "getIabContext" should {
    "return context if useragent is null but IP is valid" >> {
      val input = new EnrichedEvent()
      input.setUser_ipaddress("127.0.0.1")
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must not beEmpty)
      }
    }

    "return context if user_ipaddress is null" >> {
      val input = new EnrichedEvent()
      input.setUseragent("Firefox")
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must not beEmpty)
      }
    }

    "return no context if derived_tstamp is null" >> {
      val input = new EnrichedEvent()
      input.setUser_ipaddress("127.0.0.1")
      input.setUseragent("Firefox")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must beEmpty)
      }
    }

    "return context if user_ipaddress is invalid" >> {
      val input = new EnrichedEvent()
      input.setUser_ipaddress("invalid")
      input.setUseragent("Firefox")
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must not beEmpty)
      }
    }

    "return context if user_ipaddress is hostname (don't try to resolve it)" >> {
      val input = new EnrichedEvent()
      input.setUser_ipaddress("localhost")
      input.setUseragent("Firefox")
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must not beEmpty)
      }
    }

    "return Some if all arguments are valid" >> {
      val input = new EnrichedEvent()
      input.setUser_ipaddress("127.0.0.1")
      input.setUseragent("Firefox")
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must not beEmpty)
      }
    }

    "return context if user_ipaddress is 'unknown'" >> {
      val expected = SelfDescribingData(
        SchemaKey("com.iab.snowplow", "spiders_and_robots", "jsonschema", SchemaVer.Full(1, 0, 0)),
        json"""{"spiderOrRobot": true, "category": "SPIDER_OR_ROBOT", "reason": "FAILED_UA_INCLUDE", "primaryImpact": "UNKNOWN"}"""
      )
      val input = new EnrichedEvent()
      input.setUser_ipaddress("unknown")
      input.setUseragent("Firefox")
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must beEqualTo(List(expected)))
      }
    }

    "return no context if both useragent and user_ipaddress are null" >> {
      val input = new EnrichedEvent()
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must beEmpty)
      }
    }

    "return no context if user_ipaddress is unparseable and useragent is null" >> {
      val input = new EnrichedEvent()
      input.setUser_ipaddress("not_an_ip")
      input.setDerived_tstamp("2010-06-30 01:20:01.000")
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      for {
        iab <- iabEnrichment
        result <- EnrichmentManager
                    .getIabContext[IO](Some(iab))
                    .runS(inputState)
      } yield result must beLike {
        case acc: EnrichmentManager.Accumulation.Enriched =>
          (acc.errors must beEmpty) and (acc.contexts must beEmpty)
      }
    }
  }

  "getCollectorVersionSet" should {
    "return an enrichment failure if v_collector is null" >> {
      val input = new EnrichedEvent()
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCollectorVersionSet[IO]
        .runS(inputState)
        .map(_ must beLike {
          case acc: EnrichmentManager.Accumulation.Enriched =>
            acc.errors must not beEmpty
        })
    }

    "return an enrichment failure if v_collector is empty" >> {
      val input = new EnrichedEvent()
      input.v_collector = ""
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCollectorVersionSet[IO]
        .runS(inputState)
        .map(_ must beLike {
          case acc: EnrichmentManager.Accumulation.Enriched =>
            acc.errors must not beEmpty
        })
    }

    "return Unit if v_collector is set" >> {
      val input = new EnrichedEvent()
      input.v_collector = "v42"
      val inputState = EnrichmentManager.Accumulation.Enriched(input, Nil, Nil)
      EnrichmentManager
        .getCollectorVersionSet[IO]
        .runS(inputState)
        .map(_ must beLike {
          case acc: EnrichmentManager.Accumulation.Enriched =>
            acc.errors must beEmpty
        })
    }
  }

  "setUseragent" should {
    "replace tabs with four spaces" >> {
      val event = new EnrichedEvent()
      EnrichmentManager.setUseragent(event, Some("Mozilla\t5.0"))
      event.useragent must_== "Mozilla    5.0"
    }

    "remove CR and LF" >> {
      val event = new EnrichedEvent()
      EnrichmentManager.setUseragent(event, Some("Mozilla\r\n5.0\n"))
      event.useragent must_== "Mozilla5.0"
    }

    "keep other control characters" >> {
      val event = new EnrichedEvent()
      EnrichmentManager.setUseragent(event, Some("Mozilla\u00015.0"))
      event.useragent must_== "Mozilla\u00015.0"
    }

    "set an empty useragent as empty" >> {
      val event = new EnrichedEvent()
      EnrichmentManager.setUseragent(event, Some(""))
      event.useragent must_== ""
    }

    "leave the useragent untouched if there is none" >> {
      val event = new EnrichedEvent()
      event.useragent = "unchanged"
      EnrichmentManager.setUseragent(event, None)
      event.useragent must_== "unchanged"
    }
  }

  "enrichEvent with a useragent longer than its atomic field limit" should {
    "skip the user agent enrichments and fail atomic field length validation" >> {
      val ua = useragentOfLength(1001)
      for {
        reg <- userAgentEnrichmentsReg
        result <- enrichWithUseragent(reg, ua, AtomicFields.from(SpecHelpers.atomicFieldLimitsDefaults), emitFailed = false)
        failed <- enrichWithUseragent(reg, ua, AtomicFields.from(SpecHelpers.atomicFieldLimitsDefaults), emitFailed = true)
      } yield {
        val badRowCheck = result must beLike {
          case OptionIor.Left(badRow: BadRow.SchemaViolations) =>
            (badRow.compact must contain("useragent")) and
              (badRow.compact must contain("Field is longer than maximum allowed size 1000"))
        }
        val contextsCheck = failed must beLike {
          case OptionIor.Both(_: BadRow.SchemaViolations, enriched) =>
            (derivedContextNames(enriched) must not(containAnyOf(userAgentContextNames))) and
              (enriched.br_name must beNull)
        }
        badRowCheck and contextsCheck
      }
    }

    "run the user agent enrichments when the useragent is exactly at the limit" >> {
      val ua = useragentOfLength(1000)
      for {
        reg <- userAgentEnrichmentsReg
        result <- enrichWithUseragent(reg, ua, AtomicFields.from(SpecHelpers.atomicFieldLimitsDefaults), emitFailed = false)
      } yield result must beLike {
        case OptionIor.Right(enriched) =>
          (enriched.useragent must beEqualTo(ua)) and
            (derivedContextNames(enriched) must containAllOf(userAgentContextNames)) and
            (enriched.br_name must not beNull)
      }
    }

    "use the configured limit when it is lower than the schema default" >> {
      val atomicFields = AtomicFields.from(SpecHelpers.atomicFieldLimitsDefaults ++ Map("useragent" -> 200))
      for {
        reg <- userAgentEnrichmentsReg
        overLimit <- enrichWithUseragent(reg, useragentOfLength(201), atomicFields, emitFailed = true)
        atLimit <- enrichWithUseragent(reg, useragentOfLength(200), atomicFields, emitFailed = true)
      } yield {
        val overCheck = overLimit must beLike {
          case OptionIor.Both(badRow: BadRow.SchemaViolations, enriched) =>
            (badRow.compact must contain("Field is longer than maximum allowed size 200")) and
              (derivedContextNames(enriched) must not(containAnyOf(userAgentContextNames)))
        }
        val atCheck = atLimit must beLike {
          case OptionIor.Right(enriched) =>
            derivedContextNames(enriched) must containAllOf(userAgentContextNames)
        }
        overCheck and atCheck
      }
    }

    "still run bot detection, without the YAUAA and IAB inputs" >> {
      val clientSideBot = json"""{
        "schema": "iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
        "data": [{
          "schema": "iglu:com.snowplowanalytics.snowplow/client_side_bot_detection/jsonschema/1-0-0",
          "data": { "bot": true, "kind": "headless_chrome" }
        }]
      }"""
      for {
        uaReg <- userAgentEnrichmentsReg
        reg = uaReg.copy(
                botDetection =
                  Some(BotDetectionEnrichment(useYauaa = true, useIab = true, useAsnLookups = false, useClientSideDetection = true))
              )
        overLimit <- enrichWithUseragent(
                       reg,
                       useragentOfLength(1001),
                       AtomicFields.from(SpecHelpers.atomicFieldLimitsDefaults),
                       emitFailed = true,
                       extraParameters = Map("co" -> clientSideBot.noSpaces)
                     )
      } yield overLimit must beLike {
        case OptionIor.Both(_: BadRow.SchemaViolations, enriched) =>
          val botDetection = enriched.derived_contexts.find(_.schema.name == "bot_detection").map(_.data)
          (derivedContextNames(enriched) must not(containAnyOf(userAgentContextNames))) and
            (botDetection must beSome(json"""{"bot": true, "indicators": ["clientSideDetection"]}"""))
      }
    }
  }

  "validateEnriched" should {
    "create a SchemaViolations bad row if an atomic field is oversized" >> {
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          RawEvent(api, fatBody, None, source, context),
          featureFlags = AcceptInvalid.featureFlags.copy(acceptInvalid = false),
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Left(
                BadRow.SchemaViolations(
                  _,
                  BadRowFailure.SchemaViolations(_, NonEmptyList(FailureDetails.SchemaViolation.IgluError(schemaKey, clientError), Nil)),
                  _
                )
              ) =>
            schemaKey must beEqualTo(AtomicFields.atomicSchema)
            clientError.toString must contain("v_tracker")
            clientError.toString must contain("Field is longer than maximum allowed size")
          case other =>
            ko(s"[$other] is not a SchemaViolations bad row with one IgluError")
        }
    }

    "not create a bad row if an atomic field is oversized and acceptInvalid is set to true" >> {
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          RawEvent(api, fatBody, None, source, context),
          featureFlags = AcceptInvalid.featureFlags.copy(acceptInvalid = true),
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Right(_) => ok
          case other => ko(s"[$other] is not an enriched event")
        }
    }

    "return a SchemaViolations bad row containing both the atomic field length error and the invalid enrichment context error" >> {
      val script =
        """
        function process(event) {
          return [ { schema: "iglu:com.acme/email_sent/jsonschema/1-0-0",
                     data: {
                       emailAddress: "hello@world.com",
                       foo: "bar"
                     }
                   } ];
        }"""
      val jsEnrich = createJsEnrichment(script)
      val enrichmentReg = EnrichmentRegistry[IO](javascriptScript = List(jsEnrich))

      val rawEvent = RawEvent(api, fatBody, None, source, context)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map {
          case OptionIor.Left(
                BadRow.SchemaViolations(
                  _,
                  BadRowFailure.SchemaViolations(_,
                                                 NonEmptyList(FailureDetails.SchemaViolation.IgluError(schemaKey1, clientError1),
                                                              List(FailureDetails.SchemaViolation.IgluError(schemaKey2, clientError2))
                                                 )
                  ),
                  _
                )
              ) =>
            schemaKey1 must beEqualTo(emailSentSchema)
            clientError1.toString must contain("emailAddress2: is missing but it is required")
            schemaKey2 must beEqualTo(AtomicFields.atomicSchema)
            clientError2.toString must contain("v_tracker")
            clientError2.toString must contain("Field is longer than maximum allowed size")
          case other =>
            ko(s"[$other] is not a SchemaViolations bad row with 2 IgluError")
        }
    }

    "remove an oversized atomic field if emitFailed is set to true" >> {
      val enriched = EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          RawEvent(api, fatBody, None, source, context),
          featureFlags = AcceptInvalid.featureFlags.copy(acceptInvalid = false),
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed = true,
          SpecHelpers.DefaultMaxJsonDepth
        )

      enriched.map {
        case OptionIor.Both(_: BadRow.SchemaViolations, enriched) if Option(enriched.v_tracker).isEmpty => ok
        case other => ko(s"[$other] is not a SchemaViolations bad row and an enriched event without tracker version")
      }
    }
  }

  "Referer parser enrichment" should {

    def refererParserEnrichment: IO[RefererParserEnrichment] =
      RefererParserEnrichment
        .parse(
          json"""{
            "name": "referer_parser",
            "vendor": "com.snowplowanalytics.snowplow",
            "enabled": true,
            "parameters": {
              "internalDomains": [],
              "uri": "http://snowplow.com",
              "database": "referer-tests.json",
              "referrers": {
                "chatbot": {
                  "ChatGPT": {
                    "domains": [ "chatgpt.com" ],
                    "utm_sources": [ "chatgpt.com" ]
                  }
                }
              }
            }
          }""",
          SchemaKey("com.snowplowanalytics.snowplow", "referer_parser", "jsonschema", SchemaVer.Full(2, 0, 1)),
          localMode = true
        )
        .toEither
        .leftMap(_.head)
        .fold(
          e => IO.raiseError(new RuntimeException(e)),
          _.enrichment[IO].value.flatMap {
            case Right(rp) => IO.pure(rp)
            case Left(e) => IO.raiseError(new RuntimeException(e))
          }
        )

    def enrich(parameters: RawEventParameters) =
      refererParserEnrichment.flatMap { rp =>
        val enrichmentReg = EnrichmentRegistry[IO](refererParser = rp.some)
        EnrichmentManager.enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          RawEvent(api, parameters, None, source, context),
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed,
          SpecHelpers.DefaultMaxJsonDepth
        )
      }

    "emit a utm_referrer entity for a recognised utm_source, leaving refr_* fields untouched" >> {
      // The utm_source (ChatGPT/chatbot) and the Referer header (Google/search) deliberately disagree
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "url" -> "http://www.mysite.com/path?utm_source=chatgpt.com",
        "refr" -> "http://www.google.com/search?q=test"
      ).toOpt
      enrich(parameters).map {
        case OptionIor.Right(e) =>
          (e.derived_contexts must beLike {
            case List(SelfDescribingData(RefererParserEnrichment.utmReferrerSchema, data)) =>
              data must beEqualTo(Json.obj("source" := "ChatGPT", "medium" := "chatbot"))
          }) and
            (e.refr_source must beEqualTo("Google")) and
            (e.refr_medium must beEqualTo("search"))
        case other => ko(s"[$other] is not an enriched event")
      }
    }

    "not emit a utm_referrer entity when utm_source is absent or unrecognised" >> {
      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "url" -> "http://www.mysite.com/path?utm_source=unknown.example.com",
        "refr" -> "http://www.google.com/search?q=test"
      ).toOpt
      enrich(parameters).map {
        case OptionIor.Right(e) =>
          (e.derived_contexts must beEmpty) and
            (e.refr_source must beEqualTo("Google")) and
            (e.refr_medium must beEqualTo("search"))
        case other => ko(s"[$other] is not an enriched event")
      }
    }
  }

  "IP lookup enrichment" should {

    def ipLookupCommonTest(
      ipLookupsConfJson: Json,
      expectedOutput: Map[String, EnrichedEvent => MatchResult[Any]]
    ) = {
      val ipLookupsConf = IpLookupsEnrichment
        .parse(
          ipLookupsConfJson,
          SchemaKey(
            "com.snowplowanalytics.snowplow",
            "ip_lookups",
            "jsonschema",
            SchemaVer.Full(2, 0, 1)
          ),
          localMode = true
        )
        .toOption
        .get

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      ipLookupsConf.enrichment[IO].flatMap { ipLookupsEnrichment =>
        val enrichmentReg = EnrichmentRegistry[IO](ipLookups = ipLookupsEnrichment.some)

        def test(rawEvent: RawEvent, ip: String) = {
          val enriched = EnrichmentManager.enrichEvent[IO](
            enrichmentReg,
            client,
            processor,
            timestamp,
            rawEvent,
            AcceptInvalid.featureFlags,
            IO.unit,
            SpecHelpers.registryLookup,
            atomicFieldLimits,
            emitFailed,
            SpecHelpers.DefaultMaxJsonDepth
          )
          enriched.map {
            case OptionIor.Right(event) =>
              expectedOutput(ip)(event)
            case other =>
              ko(s"[$other] is not an enriched event")
          }
        }

        expectedOutput.keys.toList
          .map { ip =>
            val updatedRawEvent = rawEvent.copy(parameters = parameters.updated("ip", ip.some))
            test(updatedRawEvent, ip)
          }
          .sequence
          .map(_.reduce(_ and _))
      }
    }

    "add ASN derived context when only ISP database is given" >> {
      val ipLookupsConf = json"""{
          "name": "ip_lookups",
          "vendor": "com.snowplowanalytics.snowplow",
          "enabled": true,
          "parameters": {
            "geo": {
              "database": "GeoIP2-City-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "isp": {
              "database": "GeoIP2-ISP-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "domain": {
              "database": "GeoIP2-Domain-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "connectionType": {
              "database": "GeoIP2-Connection-Type-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            }
          }
        }"""

      val expectedOutput = Map(
        "67.43.156.1" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("67.43.156.1")
          event.geo_country must beEqualTo("BT")
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beEqualTo(27.5)
          event.geo_longitude must beEqualTo(90.5)
          event.geo_region_name must beNull
          event.geo_timezone must beEqualTo("Asia/Thimphu")
          event.ip_isp must beEqualTo("Loud Packet")
          event.ip_organization must beEqualTo("zudoarichikito_")
          event.ip_domain must beEqualTo("shoesfin.NET")
          event.ip_netspeed must beEqualTo("Cellular")
          event.derived_contexts must beEqualTo(
            List(
              SelfDescribingData(
                schema = IpLookupsEnrichment.asnSchema,
                data = json"""{
                "number": 35908
              }"""
              )
            )
          )
        },
        "18.11.120.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("18.11.120.0")
          event.geo_country must beNull
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beNull
          event.geo_longitude must beNull
          event.geo_region_name must beNull
          event.geo_timezone must beNull
          event.ip_isp must beEqualTo("Massachusetts Institute of Technology")
          event.ip_organization must beEqualTo("Massachusetts Institute of Technology")
          event.ip_domain must beNull
          event.ip_netspeed must beNull
          event.derived_contexts must beEqualTo(
            List(
              SelfDescribingData(
                schema = IpLookupsEnrichment.asnSchema,
                data = json"""{
                "number": 3,
                "organization": "Massachusetts Institute of Technology"
              }"""
              )
            )
          )
        },
        "8.33.20.1" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("8.33.20.1")
          event.geo_country must beNull
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beNull
          event.geo_longitude must beNull
          event.geo_region_name must beNull
          event.geo_timezone must beNull
          event.ip_isp must beEqualTo("Level 3 Communications")
          event.ip_organization must beEqualTo("Level 3 Communications")
          event.ip_domain must beNull
          event.ip_netspeed must beNull
          event.derived_contexts must beEmpty
        },
        "192.0.2.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("192.0.2.0")
          event.geo_country must beNull
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beNull
          event.geo_longitude must beNull
          event.geo_region_name must beNull
          event.geo_timezone must beNull
          event.ip_isp must beNull
          event.ip_organization must beNull
          event.ip_domain must beNull
          event.ip_netspeed must beNull
          event.derived_contexts must beEmpty
        }
      )
      ipLookupCommonTest(ipLookupsConf, expectedOutput)
    }

    "add ASN derived context when only ASN database is given" >> {
      val ipLookupsConf = json"""{
          "name": "ip_lookups",
          "vendor": "com.snowplowanalytics.snowplow",
          "enabled": true,
          "parameters": {
            "geo": {
              "database": "GeoIP2-City-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "domain": {
              "database": "GeoIP2-Domain-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "connectionType": {
              "database": "GeoIP2-Connection-Type-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "asn": {
              "database": "GeoLite2-ASN-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            }
          }
        }"""

      val expectedOutput = Map(
        "67.43.156.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("67.43.156.0")
          event.geo_country must beEqualTo("BT")
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beEqualTo(27.5)
          event.geo_longitude must beEqualTo(90.5)
          event.geo_region_name must beNull
          event.geo_timezone must beEqualTo("Asia/Thimphu")
          event.ip_isp must beNull
          event.ip_organization must beNull
          event.ip_domain must beEqualTo("shoesfin.NET")
          event.ip_netspeed must beEqualTo("Cellular")
          event.derived_contexts must beEqualTo(
            List(
              SelfDescribingData(
                schema = IpLookupsEnrichment.asnSchema,
                data = json"""{
                "number": 35908
              }"""
              )
            )
          )
        },
        "18.11.120.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("18.11.120.0")
          event.geo_country must beNull
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beNull
          event.geo_longitude must beNull
          event.geo_region_name must beNull
          event.geo_timezone must beNull
          event.ip_isp must beNull
          event.ip_organization must beNull
          event.ip_domain must beNull
          event.ip_netspeed must beNull
          event.derived_contexts must beEqualTo(
            List(
              SelfDescribingData(
                schema = IpLookupsEnrichment.asnSchema,
                data = json"""{
                "number": 3,
                "organization": "Massachusetts Institute of Technology"
              }"""
              )
            )
          )
        },
        "8.33.20.1" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("8.33.20.1")
          event.geo_country must beNull
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beNull
          event.geo_longitude must beNull
          event.geo_region_name must beNull
          event.geo_timezone must beNull
          event.ip_isp must beNull
          event.ip_organization must beNull
          event.ip_domain must beNull
          event.ip_netspeed must beNull
          event.derived_contexts must beEmpty
        },
        "192.0.2.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("192.0.2.0")
          event.geo_country must beNull
          event.geo_region must beNull
          event.geo_zipcode must beNull
          event.geo_latitude must beNull
          event.geo_longitude must beNull
          event.geo_region_name must beNull
          event.geo_timezone must beNull
          event.ip_isp must beNull
          event.ip_organization must beNull
          event.ip_domain must beNull
          event.ip_netspeed must beNull
          event.derived_contexts must beEmpty
        }
      )
      ipLookupCommonTest(ipLookupsConf, expectedOutput)
    }

    "add ASN derived context when both ISP and ASN databases are given" >> {
      val ipLookupsConf = json"""{
          "name": "ip_lookups",
          "vendor": "com.snowplowanalytics.snowplow",
          "enabled": true,
          "parameters": {
            "isp": {
              "database": "GeoIP2-ISP-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "asn": {
              "database": "GeoLite2-ASN-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            }
          }
        }"""

      val expectedOutput = Map(
        "67.43.156.1" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("67.43.156.1")
          event.ip_isp must beEqualTo("Loud Packet")
          event.ip_organization must beEqualTo("zudoarichikito_")
          event.derived_contexts must beEqualTo(
            List(
              SelfDescribingData(
                schema = IpLookupsEnrichment.asnSchema,
                data = json"""{
                "number": 35908
              }"""
              )
            )
          )
        },
        "18.11.120.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("18.11.120.0")
          event.ip_isp must beEqualTo("Massachusetts Institute of Technology")
          event.ip_organization must beEqualTo("Massachusetts Institute of Technology")
          event.derived_contexts must beEqualTo(
            List(
              SelfDescribingData(
                schema = IpLookupsEnrichment.asnSchema,
                data = json"""{
                "number": 3,
                "organization": "Massachusetts Institute of Technology"
              }"""
              )
            )
          )
        },
        "8.33.20.1" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("8.33.20.1")
          event.ip_isp must beEqualTo("Level 3 Communications")
          event.ip_organization must beEqualTo("Level 3 Communications")
          event.derived_contexts must beEmpty
        },
        "192.0.2.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("192.0.2.0")
          event.ip_isp must beNull
          event.ip_organization must beNull
          event.derived_contexts must beEmpty
        }
      )
      ipLookupCommonTest(ipLookupsConf, expectedOutput)
    }

    "not add ASN derived context when neither ISP or ASN database is given" >> {
      val ipLookupsConf = json"""{
          "name": "ip_lookups",
          "vendor": "com.snowplowanalytics.snowplow",
          "enabled": true,
          "parameters": {
            "geo": {
              "database": "GeoIP2-City-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "domain": {
              "database": "GeoIP2-Domain-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            },
            "connectionType": {
              "database": "GeoIP2-Connection-Type-Test.mmdb",
              "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
            }
          }
        }"""

      val expectedOutput = Map(
        "67.43.156.1" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("67.43.156.1")
          event.derived_contexts must beEmpty
        },
        "18.11.120.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("18.11.120.0")
          event.derived_contexts must beEmpty
        },
        "8.33.20.1" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("8.33.20.1")
          event.derived_contexts must beEmpty
        },
        "192.0.2.0" -> { event: EnrichedEvent =>
          event.user_ipaddress must beEqualTo("192.0.2.0")
          event.derived_contexts must beEmpty
        }
      )
      ipLookupCommonTest(ipLookupsConf, expectedOutput)
    }

    "run IP lookups before anon_ip so geo_country reflects original IP" >> {
      val ipLookupsConf = IpLookupsEnrichment
        .parse(
          json"""{
            "name": "ip_lookups",
            "vendor": "com.snowplowanalytics.snowplow",
            "enabled": true,
            "parameters": {
              "geo": {
                "database": "GeoIP2-City-Test.mmdb",
                "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
              }
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow",
            "ip_lookups",
            "jsonschema",
            SchemaVer.Full(2, 0, 0)
          ),
          localMode = true
        )
        .toOption
        .get

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web"
      ).toOpt
      // 175.16.199.0 resolves to CN (China) in GeoIP2-City-Test.mmdb
      val contextWithKnownIp = context.copy(ipAddress = "175.16.199.0".some)
      val rawEvent = RawEvent(api, parameters, None, source, contextWithKnownIp)
      for {
        ipLookup <- ipLookupsConf.enrichment[IO]
        regWithIpAndAnon = EnrichmentRegistry[IO](
                             ipLookups = Some(ipLookup),
                             anonIp = Some(AnonIpEnrichment(AnonIPv4Octets(2), AnonIPv6Segments(2)))
                           )
        result <- EnrichmentManager.enrichEvent[IO](
                    regWithIpAndAnon,
                    client,
                    processor,
                    timestamp,
                    rawEvent,
                    AcceptInvalid.featureFlags,
                    IO.unit,
                    SpecHelpers.registryLookup,
                    atomicFieldLimits,
                    emitFailed,
                    SpecHelpers.DefaultMaxJsonDepth
                  )
      } yield result must beLike {
        case OptionIor.Right(e) =>
          (e.geo_country must beEqualTo("CN")) and
            (e.user_ipaddress must beEqualTo("175.16.x.x"))
      }
    }
  }

  "ASN lookups enrichment" should {
    "mark ASN context as bot when ASN is in bot list" >> {
      val ipLookupsConf = IpLookupsEnrichment
        .parse(
          json"""{
            "name": "ip_lookups",
            "vendor": "com.snowplowanalytics.snowplow",
            "enabled": true,
            "parameters": {
              "isp": {
                "database": "GeoIP2-ISP-Test.mmdb",
                "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
              }
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow",
            "ip_lookups",
            "jsonschema",
            SchemaVer.Full(2, 0, 0)
          ),
          localMode = true
        )
        .toOption
        .get

      val asnLookupsConf = AsnLookupsEnrichment
        .parse(
          json"""{
            "name": "asn_lookups",
            "vendor": "com.snowplowanalytics.snowplow.enrichments",
            "enabled": true,
            "parameters": {
              "botAsns": [
                {"asn": 35908, "entity": "Loud Packet"}
              ]
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow.enrichments",
            "asn_lookups",
            "jsonschema",
            SchemaVer.Full(1, 0, 0)
          ),
          localMode = false
        )
        .toOption
        .get

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ip" -> "67.43.156.1"
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      for {
        ipLookup <- ipLookupsConf.enrichment[IO]
        asnLookup <- asnLookupsConf.enrichment[IO].value
        registry = EnrichmentRegistry[IO](ipLookups = Some(ipLookup), asnLookups = asnLookup.toOption)
        output <- EnrichmentManager.enrichEvent[IO](
                    registry,
                    client,
                    processor,
                    timestamp,
                    rawEvent,
                    AcceptInvalid.featureFlags,
                    IO.unit,
                    SpecHelpers.registryLookup,
                    atomicFieldLimits,
                    false,
                    SpecHelpers.DefaultMaxJsonDepth
                  )
      } yield output must beLike {
        case OptionIor.Right(out: EnrichedEvent) =>
          out.derived_contexts must beLike {
            case List(asnContext) =>
              (asnContext.schema must beEqualTo(IpLookupsEnrichment.asnSchema)) and
                (asnContext.data.hcursor.get[Long]("number") must beRight(35908L)) and
                (asnContext.data.hcursor.get[Boolean]("likelyBot") must beRight(true))
          }
      }
    }

    "not mark ASN context as bot (likelyBot=false) when ASN is not in bot list" >> {
      val ipLookupsConf = IpLookupsEnrichment
        .parse(
          json"""{
            "name": "ip_lookups",
            "vendor": "com.snowplowanalytics.snowplow",
            "enabled": true,
            "parameters": {
              "isp": {
                "database": "GeoIP2-ISP-Test.mmdb",
                "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
              }
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow",
            "ip_lookups",
            "jsonschema",
            SchemaVer.Full(2, 0, 0)
          ),
          localMode = true
        )
        .toOption
        .get

      val asnLookupsConf = AsnLookupsEnrichment
        .parse(
          json"""{
            "name": "asn_lookups",
            "vendor": "com.snowplowanalytics.snowplow.enrichments",
            "enabled": true,
            "parameters": {
              "botAsns": [
                {"asn": 9999, "entity": "Some other ASN"}
              ]
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow.enrichments",
            "asn_lookups",
            "jsonschema",
            SchemaVer.Full(1, 0, 0)
          ),
          localMode = false
        )
        .toOption
        .get

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ip" -> "67.43.156.1"
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      for {
        ipLookup <- ipLookupsConf.enrichment[IO]
        asnLookup <- asnLookupsConf.enrichment[IO].value
        registry = EnrichmentRegistry[IO](ipLookups = Some(ipLookup), asnLookups = asnLookup.toOption)
        output <- EnrichmentManager.enrichEvent[IO](
                    registry,
                    client,
                    processor,
                    timestamp,
                    rawEvent,
                    AcceptInvalid.featureFlags,
                    IO.unit,
                    SpecHelpers.registryLookup,
                    atomicFieldLimits,
                    false,
                    SpecHelpers.DefaultMaxJsonDepth
                  )
      } yield output must beLike {
        case OptionIor.Right(out: EnrichedEvent) =>
          out.derived_contexts must beLike {
            case List(asnContext) =>
              (asnContext.schema must beEqualTo(IpLookupsEnrichment.asnSchema)) and
                (asnContext.data.hcursor.get[Long]("number") must beRight(35908L)) and
                (asnContext.data.hcursor.get[Boolean]("likelyBot") must beRight(false))
          }
      }
    }

    "not enrich ASN context when platform is in bypass list" >> {
      val ipLookupsConf = IpLookupsEnrichment
        .parse(
          json"""{
            "name": "ip_lookups",
            "vendor": "com.snowplowanalytics.snowplow",
            "enabled": true,
            "parameters": {
              "isp": {
                "database": "GeoIP2-ISP-Test.mmdb",
                "uri": "http://snowplow-hosted-assets.s3.amazonaws.com/third-party/maxmind"
              }
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow",
            "ip_lookups",
            "jsonschema",
            SchemaVer.Full(2, 0, 0)
          ),
          localMode = true
        )
        .toOption
        .get

      val asnLookupsConf = AsnLookupsEnrichment
        .parse(
          json"""{
            "name": "asn_lookups",
            "vendor": "com.snowplowanalytics.snowplow.enrichments",
            "enabled": true,
            "parameters": {
              "botAsns": [
                {"asn": 35908, "entity": "Loud Packet"}
              ],
              "bypassPlatforms": ["srv"]
            }
          }""",
          SchemaKey(
            "com.snowplowanalytics.snowplow.enrichments",
            "asn_lookups",
            "jsonschema",
            SchemaVer.Full(1, 0, 0)
          ),
          localMode = false
        )
        .toOption
        .get

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "srv",
        "ip" -> "67.43.156.1"
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      for {
        ipLookup <- ipLookupsConf.enrichment[IO]
        asnLookup <- asnLookupsConf.enrichment[IO].value
        registry = EnrichmentRegistry[IO](ipLookups = Some(ipLookup), asnLookups = asnLookup.toOption)
        output <- EnrichmentManager.enrichEvent[IO](
                    registry,
                    client,
                    processor,
                    timestamp,
                    rawEvent,
                    AcceptInvalid.featureFlags,
                    IO.unit,
                    SpecHelpers.registryLookup,
                    atomicFieldLimits,
                    false,
                    SpecHelpers.DefaultMaxJsonDepth
                  )
      } yield output must beLike {
        case OptionIor.Right(out: EnrichedEvent) =>
          out.derived_contexts must beLike {
            case List(asnContext) =>
              (asnContext.schema must beEqualTo(IpLookupsEnrichment.asnSchema)) and
                (asnContext.data.hcursor.get[Long]("number") must beRight(35908L)) and
                (asnContext.data.hcursor.keys.toList.flatten must not(contain("likelyBot")))
          }
      }
    }
  }

  "setDerivedContexts" should {
    val sv = Failure.SchemaViolation(
      schemaViolation = FailureDetails.SchemaViolation.NotJson("testField", "testValue".some, "testError"),
      source = "testSource",
      data = Json.obj("testKey" := "testValue"),
      etlTstamp = etlTstamp
    )
    val ef = Failure.EnrichmentFailure(
      FailureDetails.EnrichmentFailure(
        None,
        FailureDetails.EnrichmentFailureMessage.Simple("testError")
      ),
      etlTstamp
    )
    val emailSentSDJ = SelfDescribingData.parse[Json](jparse(emailSent).toOption.get).toOption.get
    "set derived contexts correctly if enrichment result has only failures" >> {
      val enriched = new EnrichedEvent()
      EnrichmentManager.setDerivedContexts(enriched, List[Failure](sv, ef, sv, ef), Nil, processor)
      val schemas = enriched.derived_contexts.map(_.schema)
      schemas.size must beEqualTo(4)
      forall(schemas)(s => s must beEqualTo(Failure.failureSchemaKey))
    }
    "set derived contexts correctly if enrichment result has only contexts" >> {
      val enriched = new EnrichedEvent()
      EnrichmentManager.setDerivedContexts(enriched, Nil, List(emailSentSDJ, emailSentSDJ), processor)
      val schemas = enriched.derived_contexts.map(_.schema)
      schemas.size must beEqualTo(2)
      forall(schemas)(s => s must beEqualTo(emailSentSchema))
    }
    "set derived contexts correctly if enrichment result has both failures and contexts" >> {
      val enriched = new EnrichedEvent()
      EnrichmentManager.setDerivedContexts(enriched, List[Failure](sv, ef, sv, ef), List(emailSentSDJ, emailSentSDJ), processor)
      val schemas = enriched.derived_contexts.map(_.schema)
      schemas.size must beEqualTo(6)
      schemas.count(_ === Failure.failureSchemaKey) must beEqualTo(4)
      schemas.count(_ === emailSentSchema) must beEqualTo(2)
    }
  }

  "drop" should {
    val defaultScript = """
        function process(event) {
          event.drop();
        }"""
    val defaultParameters = Map(
      "e" -> "pp",
      "tv" -> "js-0.13.1",
      "p" -> "web"
    ).toOpt
    val defaultMatcher: OptionIor[BadRow, EnrichedEvent] => MatchResult[Any] = {
      case OptionIor.None => ok
      case other => ko(s"[$other] is not a None")
    }

    def commonDropTest(
      matcher: OptionIor[BadRow, EnrichedEvent] => MatchResult[Any] = defaultMatcher,
      script: String = defaultScript,
      parameters: Map[String, Option[String]] = defaultParameters,
      emitFailed: Boolean = false,
      collectorName: String = source.name
    ) = {
      val jsEnrich = createJsEnrichment(script)
      val enrichmentReg = EnrichmentRegistry[IO](javascriptScript = List(jsEnrich))

      val rawEvent = RawEvent(api, parameters, None, source.copy(name = collectorName), context)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map(matcher)
    }

    "drop good event" >> {
      commonDropTest()
    }

    "drop event that should end up as SchemaViolations bad row normally" >> {
      commonDropTest(
        parameters = Map(
          "e" -> "ue",
          "tv" -> "js-0.13.1",
          "p" -> "web",
          "ue_pr" ->
            """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "unallowedAdditionalField": "foo@bar.org"
              }
            }
          }"""
        ).toOpt
      )
    }

    "drop event with oversized atomic field" >> {
      commonDropTest(parameters = fatBody)
    }

    "drop event that should end up as failed event normally when emitFailed is true" >> {
      commonDropTest(parameters = fatBody, emitFailed = true)
    }

    "drop event with multiple failures" >> {
      commonDropTest(
        parameters = Map(
          "e" -> "ue",
          "tv" -> "js-0.13.1",
          "p" -> "web",
          "tr_tt" -> "not number",
          "ue_pr" ->
            """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "unallowedAdditionalField": "foo@bar.org"
              }
            }
          }"""
        ).toOpt,
        collectorName = ""
      )
    }

    "drop event with multiple failures when emitFailed is true" >> {
      commonDropTest(
        parameters = Map(
          "e" -> "ue",
          "tv" -> "js-0.13.1",
          "p" -> "web",
          "tr_tt" -> "not number",
          "ue_pr" ->
            """
          {
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data": {
                "emailAddress": "hello@world.com",
                "emailAddress2": "foo@bar.org",
                "unallowedAdditionalField": "foo@bar.org"
              }
            }
          }"""
        ).toOpt,
        collectorName = "",
        emitFailed = true
      )
    }
  }

  "eraseDerived_contexts" should {
    val defaultParameters = Map(
      "e" -> "pp",
      "tv" -> "js-0.13.1",
      "p" -> "web"
    ).toOpt

    def commonEraseDerivedContextsTest(
      matcher: OptionIor[BadRow, EnrichedEvent] => MatchResult[Any],
      scripts: List[String],
      parameters: Map[String, Option[String]] = defaultParameters,
      emitFailed: Boolean = false,
      collectorName: String = source.name
    ) = {
      val jsEnrichList = scripts.map(s => createJsEnrichment(s))
      val enrichmentReg = EnrichmentRegistry[IO](
        javascriptScript = jsEnrichList,
        httpHeaderExtractor = Some(HttpHeaderExtractorEnrichment(".*".r))
      )

      val headerContext = context.copy(headers = List("X-Tract-Me: moo"))
      val rawEvent = RawEvent(api, parameters, None, source.copy(name = collectorName), headerContext)
      EnrichmentManager
        .enrichEvent[IO](
          enrichmentReg,
          client,
          processor,
          timestamp,
          rawEvent,
          AcceptInvalid.featureFlags,
          IO.unit,
          SpecHelpers.registryLookup,
          atomicFieldLimits,
          emitFailed,
          SpecHelpers.DefaultMaxJsonDepth
        )
        .map(matcher)
    }

    "not have any effect if it isn't called in JS enrichment script" >> {
      commonEraseDerivedContextsTest(
        scripts = List("""
          function process(event) {
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/consent_withdrawn/jsonschema/1-0-0","data":{"all": false}}]
          }"""),
        matcher = {
          case OptionIor.Right(enriched) =>
            enriched.derived_contexts must beEqualTo(
              List(
                SelfDescribingData(
                  SchemaKey.fromUri("iglu:com.snowplowanalytics.snowplow/consent_withdrawn/jsonschema/1-0-0").toOption.get,
                  json"""{"all":false}"""
                ),
                SelfDescribingData(
                  SchemaKey.fromUri("iglu:org.ietf/http_header/jsonschema/1-0-0").toOption.get,
                  json"""{"name":"X-Tract-Me","value":"moo"}"""
                )
              )
            )
          case _ => ko
        }
      )
    }

    "erase existing derived contexts and only JS enrichment result should be returned as derived context" >> {
      commonEraseDerivedContextsTest(
        scripts = List("""
          function process(event) {
            event.eraseDerived_contexts();
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/consent_withdrawn/jsonschema/1-0-0","data":{"all": false}}]
          }"""),
        matcher = {
          case OptionIor.Right(enriched) =>
            enriched.derived_contexts must beEqualTo(
              List(
                SelfDescribingData(
                  SchemaKey.fromUri("iglu:com.snowplowanalytics.snowplow/consent_withdrawn/jsonschema/1-0-0").toOption.get,
                  json"""{"all":false}"""
                )
              )
            )
          case _ => ko
        }
      )
    }

    "erase existing derived contexts and derived contexts should be empty if JS enrichment script result is empty" >> {
      commonEraseDerivedContextsTest(
        scripts = List("""
          function process(event) {
            event.eraseDerived_contexts();
            return []
          }"""),
        matcher = {
          case OptionIor.Right(enriched) =>
            enriched.derived_contexts must beEmpty
          case _ => ko
        }
      )
    }

    "erase existing derived contexts with multiple JS enrichments" >> {
      commonEraseDerivedContextsTest(
        scripts = List(
          """
          function process(event) {
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0","data":{"backgroundIndex": 1}}]
          }""",
          """
          function process(event) {
            event.eraseDerived_contexts();
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0","data":{"backgroundIndex": 2}}]
          }""",
          """
          function process(event) {
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0","data":{"backgroundIndex": 3}}]
          }""",
          """
          function process(event) {
            event.eraseDerived_contexts();
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0","data":{"backgroundIndex": 4}}]
          }""",
          """
          function process(event) {
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0","data":{"backgroundIndex": 5}}]
          }""",
          """
          function process(event) {
            return [{"schema":"iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0","data":{"backgroundIndex": 6}}]
          }"""
        ),
        matcher = {
          case OptionIor.Right(enriched) =>
            enriched.derived_contexts must beEqualTo(
              List(
                SelfDescribingData(
                  SchemaKey.fromUri("iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0").toOption.get,
                  json"""{"backgroundIndex":6}"""
                ),
                SelfDescribingData(
                  SchemaKey.fromUri("iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0").toOption.get,
                  json"""{"backgroundIndex":5}"""
                ),
                SelfDescribingData(
                  SchemaKey.fromUri("iglu:com.snowplowanalytics.snowplow/application_background/jsonschema/1-0-0").toOption.get,
                  json"""{"backgroundIndex":4}"""
                )
              )
            )
          case _ => ko
        }
      )
    }

    "attach event spec validation context even when schema validation fails" >> {
      val emailSentKey = SchemaKey("com.acme", "email_sent", "jsonschema", SchemaVer.Full(1, 0, 0))
      val eventSpecSchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "event_specification", "jsonschema", SchemaVer.Full(1, 0, 4))
      val validationFailureSchemaKey =
        SchemaKey("com.snowplowanalytics.snowplow", "event_specification_validation", "jsonschema", SchemaVer.Full(1, 0, 0))
      val specId = "test-spec-id"

      val spec = EventSpecEnrichment.EventSpec(
        id = specId,
        name = "Test spec",
        version = Some(0),
        schemaKey = emailSentKey,
        constraint = None,
        entities = List(
          EventSpecEnrichment.Entity(
            schemaKey = SchemaKey("com.acme", "required_entity", "jsonschema", SchemaVer.Full(1, 0, 0)),
            minCardinality = Some(1),
            maxCardinality = None,
            constraint = None
          )
        )
      )

      val parameters = Map(
        "e" -> "ue",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "ue_pr" ->
          s"""{
            "schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0",
            "data":{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data":{
                "emailAddress":"hello@world.com",
                "emailAddress2":"foo@bar.org",
                "unallowedAdditionalField":"triggers-schema-validation-failure"
              }
            }
          }""",
        "co" ->
          s"""{
            "schema":"iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data":[{
              "schema":"${eventSpecSchemaKey.toSchemaUri}",
              "data":{"id":"$specId","version":0}
            }]
          }"""
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      EventSpecEnrichment.createFromSpecs[IO](List(spec), eventSpecEnrichmentConfigKey).flatMap {
        case Left(e) => IO.raiseError(new RuntimeException(e))
        case Right(ese) =>
          val reg: EnrichmentRegistry[IO] = enrichmentReg.copy(eventSpec = Some(ese))
          EnrichmentManager
            .enrichEvent[IO](
              reg,
              client,
              processor,
              timestamp,
              rawEvent,
              AcceptInvalid.featureFlags,
              IO.unit,
              SpecHelpers.registryLookup,
              atomicFieldLimits,
              emitFailed = true,
              SpecHelpers.DefaultMaxJsonDepth
            )
            .map {
              case OptionIor.Both(_: BadRow.SchemaViolations, enrichedEvent) =>
                val hasSchemaFailure = enrichedEvent.derived_contexts.exists(_.schema === Failure.failureSchemaKey)
                val hasEventSpecFailure = enrichedEvent.derived_contexts.exists(_.schema === validationFailureSchemaKey)
                (hasSchemaFailure must beTrue) and (hasEventSpecFailure must beTrue)
              case other => ko(s"Expected Both(SchemaViolations, EnrichedEvent) but got $other")
            }
      }
    }

    "attach event spec validation context for page_ping even when schema validation fails on context" >> {
      val pagePingSchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "page_ping", "jsonschema", SchemaVer.Full(1, 0, 0))
      val eventSpecSchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "event_specification", "jsonschema", SchemaVer.Full(1, 0, 4))
      val validationFailureSchemaKey =
        SchemaKey("com.snowplowanalytics.snowplow", "event_specification_validation", "jsonschema", SchemaVer.Full(1, 0, 0))
      val specId = "test-page-ping-spec"

      val spec = EventSpecEnrichment.EventSpec(
        id = specId,
        name = "Page ping spec",
        version = Some(0),
        schemaKey = pagePingSchemaKey,
        constraint = None,
        entities = List(
          EventSpecEnrichment.Entity(
            schemaKey = SchemaKey("com.acme", "required_entity", "jsonschema", SchemaVer.Full(1, 0, 0)),
            minCardinality = Some(1),
            maxCardinality = None,
            constraint = None
          )
        )
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          s"""{
            "schema":"iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data":[
              {
                "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
                "data":{
                  "emailAddress":"hello@world.com",
                  "emailAddress2":"foo@bar.org",
                  "unallowedAdditionalField":"triggers-schema-validation-failure"
                }
              },
              {
                "schema":"${eventSpecSchemaKey.toSchemaUri}",
                "data":{"id":"$specId","version":0}
              }
            ]
          }"""
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      EventSpecEnrichment.createFromSpecs[IO](List(spec), eventSpecEnrichmentConfigKey).flatMap {
        case Left(e) => IO.raiseError(new RuntimeException(e))
        case Right(ese) =>
          val reg: EnrichmentRegistry[IO] = enrichmentReg.copy(eventSpec = Some(ese))
          EnrichmentManager
            .enrichEvent[IO](
              reg,
              client,
              processor,
              timestamp,
              rawEvent,
              AcceptInvalid.featureFlags,
              IO.unit,
              SpecHelpers.registryLookup,
              atomicFieldLimits,
              emitFailed = true,
              SpecHelpers.DefaultMaxJsonDepth
            )
            .map {
              case OptionIor.Both(_: BadRow.SchemaViolations, enrichedEvent) =>
                val hasSchemaFailure = enrichedEvent.derived_contexts.exists(_.schema === Failure.failureSchemaKey)
                val hasEventSpecFailure = enrichedEvent.derived_contexts.exists(_.schema === validationFailureSchemaKey)
                (hasSchemaFailure must beTrue) and (hasEventSpecFailure must beTrue)
              case other => ko(s"Expected Both(SchemaViolations, EnrichedEvent) but got $other")
            }
      }
    }

    "attach event spec inference context for page_ping even when schema validation fails on context" >> {
      val pagePingSchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "page_ping", "jsonschema", SchemaVer.Full(1, 0, 0))
      val eventSpecSchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "event_specification", "jsonschema", SchemaVer.Full(1, 0, 4))
      val specId = "test-page-ping-inference-spec"

      val spec = EventSpecEnrichment.EventSpec(
        id = specId,
        name = "Page ping inference spec",
        version = Some(0),
        schemaKey = pagePingSchemaKey,
        constraint = None,
        entities = List.empty
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "co" ->
          s"""{
            "schema":"iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data":[{
              "schema":"iglu:com.acme/email_sent/jsonschema/1-0-0",
              "data":{
                "emailAddress":"hello@world.com",
                "emailAddress2":"foo@bar.org",
                "unallowedAdditionalField":"triggers-schema-validation-failure"
              }
            }]
          }"""
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      EventSpecEnrichment.createFromSpecs[IO](List(spec), eventSpecEnrichmentConfigKey).flatMap {
        case Left(e) => IO.raiseError(new RuntimeException(e))
        case Right(ese) =>
          val reg: EnrichmentRegistry[IO] = enrichmentReg.copy(eventSpec = Some(ese))
          EnrichmentManager
            .enrichEvent[IO](
              reg,
              client,
              processor,
              timestamp,
              rawEvent,
              AcceptInvalid.featureFlags,
              IO.unit,
              SpecHelpers.registryLookup,
              atomicFieldLimits,
              emitFailed = true,
              SpecHelpers.DefaultMaxJsonDepth
            )
            .map {
              case OptionIor.Both(_: BadRow.SchemaViolations, enrichedEvent) =>
                val hasEventSpecContext = enrichedEvent.derived_contexts.exists(_.schema === eventSpecSchemaKey)
                hasEventSpecContext must beTrue
              case other => ko(s"Expected Both(SchemaViolations, EnrichedEvent) but got $other")
            }
      }
    }

    "route the event to bad and keep the validation context when the spec has sendInvalidToBad" >> {
      val pagePingSchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "page_ping", "jsonschema", SchemaVer.Full(1, 0, 0))
      val eventSpecSchemaKey = SchemaKey("com.snowplowanalytics.snowplow", "event_specification", "jsonschema", SchemaVer.Full(1, 0, 4))
      val validationFailureSchemaKey =
        SchemaKey("com.snowplowanalytics.snowplow", "event_specification_validation", "jsonschema", SchemaVer.Full(1, 0, 0))
      val specId = "test-routing-spec"

      val failingConstraint = json"""{
        "type": "object",
        "properties": {
          "page_url": { "enum": ["test.com"], "type": "string" }
        },
        "additionalProperties": true
      }"""

      val spec = EventSpecEnrichment.EventSpec(
        id = specId,
        name = "Routing spec",
        version = Some(0),
        schemaKey = pagePingSchemaKey,
        constraint = Some(failingConstraint),
        entities = List.empty,
        sendInvalidToBad = Some(true)
      )

      val parameters = Map(
        "e" -> "pp",
        "tv" -> "js-0.13.1",
        "p" -> "web",
        "url" -> "http://wrong.com",
        "co" ->
          s"""{
            "schema":"iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0",
            "data":[{
              "schema":"${eventSpecSchemaKey.toSchemaUri}",
              "data":{"id":"$specId","version":0}
            }]
          }"""
      ).toOpt

      val rawEvent = RawEvent(api, parameters, None, source, context)

      EventSpecEnrichment.createFromSpecs[IO](List(spec), eventSpecEnrichmentConfigKey).flatMap {
        case Left(e) => IO.raiseError(new RuntimeException(e))
        case Right(ese) =>
          val reg: EnrichmentRegistry[IO] = enrichmentReg.copy(eventSpec = Some(ese))
          EnrichmentManager
            .enrichEvent[IO](
              reg,
              client,
              processor,
              timestamp,
              rawEvent,
              AcceptInvalid.featureFlags,
              IO.unit,
              SpecHelpers.registryLookup,
              atomicFieldLimits,
              emitFailed = true,
              SpecHelpers.DefaultMaxJsonDepth
            )
            .map {
              case OptionIor.Both(br: BadRow.EnrichmentFailures, enrichedEvent) =>
                val attributedToEventSpec =
                  br.failure.messages.exists(_.enrichment.exists(_.schemaKey === eventSpecEnrichmentConfigKey))
                val hasValidationContext = enrichedEvent.derived_contexts.exists(_.schema === validationFailureSchemaKey)
                (attributedToEventSpec must beTrue) and (hasValidationContext must beTrue)
              case other => ko(s"Expected Both(EnrichmentFailures, EnrichedEvent) but got $other")
            }
      }
    }

  }

  "EStateT.fromIorF" should {
    val ctx0 = SelfDescribingData[Json](SchemaKey("com.acme", "ctx0", "jsonschema", SchemaVer.Full(1, 0, 0)), Json.obj())
    val ctx1 = SelfDescribingData[Json](SchemaKey("com.acme", "ctx1", "jsonschema", SchemaVer.Full(1, 0, 0)), Json.obj())
    val err0 = FailureDetails.EnrichmentFailure(None, FailureDetails.EnrichmentFailureMessage.Simple("err0"))
    val err1 = FailureDetails.EnrichmentFailure(None, FailureDetails.EnrichmentFailureMessage.Simple("err1"))

    "add contexts and no errors for Ior.Right" >> {
      val inputState = EnrichmentManager.Accumulation.Enriched(new EnrichedEvent(), Nil, Nil)
      EnrichmentManager.EStateT
        .fromIorF[IO] {
          case (_, _) =>
            IO.pure(Ior.right[NonEmptyList[FailureDetails.EnrichmentFailure], List[SelfDescribingData[Json]]](List(ctx1)))
        }
        .runS(inputState)
        .map(_ must beLike {
          case acc: EnrichmentManager.Accumulation.Enriched =>
            (acc.errors must beEmpty) and (acc.contexts must beEqualTo(List(ctx1)))
        })
    }

    "add errors and no contexts for Ior.Left" >> {
      val inputState = EnrichmentManager.Accumulation.Enriched(new EnrichedEvent(), Nil, Nil)
      EnrichmentManager.EStateT
        .fromIorF[IO] {
          case (_, _) =>
            IO.pure(Ior.left[NonEmptyList[FailureDetails.EnrichmentFailure], List[SelfDescribingData[Json]]](NonEmptyList.one(err1)))
        }
        .runS(inputState)
        .map(_ must beLike {
          case acc: EnrichmentManager.Accumulation.Enriched =>
            (acc.errors must beEqualTo(List(err1))) and (acc.contexts must beEmpty)
        })
    }

    "add both errors and contexts for Ior.Both, prepended to existing state" >> {
      val inputState = EnrichmentManager.Accumulation.Enriched(new EnrichedEvent(), List(err0), List(ctx0))
      EnrichmentManager.EStateT
        .fromIorF[IO] {
          case (_, _) =>
            IO.pure(
              Ior.both[NonEmptyList[FailureDetails.EnrichmentFailure], List[SelfDescribingData[Json]]](
                NonEmptyList.one(err1),
                List(ctx1)
              )
            )
        }
        .runS(inputState)
        .map(_ must beLike {
          case acc: EnrichmentManager.Accumulation.Enriched =>
            (acc.errors must beEqualTo(List(err1, err0))) and (acc.contexts must beEqualTo(List(ctx1, ctx0)))
        })
    }
  }
}

object EnrichmentManagerSpec {

  val eventSpecEnrichmentConfigKey =
    SchemaKey("com.snowplowanalytics.snowplow.enrichments", "event_spec_enrichment_config", "jsonschema", SchemaVer.Full(1, 0, 0))

  val enrichmentReg = EnrichmentRegistry[IO](yauaa = Some(YauaaEnrichment(None)))
  val client = SpecHelpers.client
  val processor = Processor("ssc-tests", "0.0.0")
  val timestamp = DateTime.now()

  val api = CollectorPayload.Api("com.snowplowanalytics.snowplow", "tp2")
  val source = CollectorPayload.Source("clj-tomcat", "UTF-8", None)
  val context = CollectorPayload.Context(
    DateTime.parse("2013-08-29T00:18:48.000+00:00"),
    "37.157.33.123".some,
    None,
    None,
    Nil,
    None
  )

  val atomicFieldLimits = AtomicFields.from(Map("v_tracker" -> 100))

  val userAgentContextNames = List("ua_parser_context", "yauaa_context", "spiders_and_robots")

  val enrichmentConfigKey = SchemaKey("vendor", "name", "format", SchemaVer.Full(1, 0, 0))

  /** A registry with every enrichment that parses the useragent. */
  def userAgentEnrichmentsReg: IO[EnrichmentRegistry[IO]] =
    for {
      iab <- iabEnrichment
      uaParser <- UaParserConf(enrichmentConfigKey, None)
                    .enrichment[IO]
                    .value
                    .flatMap(e => IO.fromEither(e.leftMap(new RuntimeException(_))))
    } yield EnrichmentRegistry[IO](
      iab = Some(iab),
      userAgentUtils = Some(UserAgentUtilsEnrichment(enrichmentConfigKey)),
      uaParser = Some(uaParser),
      yauaa = Some(YauaaEnrichment(None))
    )

  /** A Firefox useragent padded to the given length. */
  def useragentOfLength(length: Int): String = {
    val firefox = "Mozilla/5.0 (X11; Linux x86_64; rv:75.0) Gecko/20100101 Firefox/75.0"
    firefox + " " + ("a" * (length - firefox.length - 1))
  }

  def enrichWithUseragent(
    reg: EnrichmentRegistry[IO],
    useragent: String,
    atomicFields: AtomicFields,
    emitFailed: Boolean,
    extraParameters: Map[String, String] = Map.empty
  ): IO[OptionIor[BadRow, EnrichedEvent]] = {
    val parameters = (Map("e" -> "pp", "tv" -> "js-0.13.1", "p" -> "web", "dtm" -> "1593500000000") ++ extraParameters).toOpt
    val rawEvent = RawEvent(api, parameters, None, source, context.copy(useragent = Some(useragent)))
    EnrichmentManager.enrichEvent[IO](
      reg,
      client,
      processor,
      timestamp,
      rawEvent,
      AcceptInvalid.featureFlags,
      IO.unit,
      SpecHelpers.registryLookup,
      atomicFields,
      emitFailed,
      SpecHelpers.DefaultMaxJsonDepth
    )
  }

  def derivedContextNames(enriched: EnrichedEvent): List[String] =
    enriched.derived_contexts.map(_.schema.name)

  val leanBody = Map(
    "e" -> "pp",
    "tv" -> "js-0.13.1",
    "p" -> "web"
  ).toOpt

  val fatBody = Map(
    "e" -> "pp",
    "tv" -> s"${"s" * 500}",
    "p" -> "web"
  ).toOpt

  val iabEnrichment = IabEnrichment
    .parse(
      json"""{
      "name": "iab_spiders_and_robots_enrichment",
      "vendor": "com.snowplowanalytics.snowplow.enrichments",
      "enabled": false,
      "parameters": {
        "ipFile": {
          "database": "ip_exclude_current_cidr.txt",
          "uri": "s3://my-private-bucket/iab"
        },
        "excludeUseragentFile": {
          "database": "exclude_current.txt",
          "uri": "s3://my-private-bucket/iab"
        },
        "includeUseragentFile": {
          "database": "include_current.txt",
          "uri": "s3://my-private-bucket/iab"
        }
      }
    }""",
      SchemaKey(
        "com.snowplowanalytics.snowplow.enrichments",
        "iab_spiders_and_robots_enrichment",
        "jsonschema",
        SchemaVer.Full(1, 0, 0)
      ),
      true
    )
    .toOption
    .getOrElse(throw new RuntimeException("IAB enrichment couldn't be initialised")) // to make sure it's not none
    .enrichment[IO]

  val emailSentSchema =
    SchemaKey(
      "com.acme",
      "email_sent",
      "jsonschema",
      SchemaVer.Full(1, 0, 0)
    )

  val emailSent = s"""{
    "schema": "${emailSentSchema.toSchemaUri}",
    "data": {
      "emailAddress": "hello@world.com",
      "emailAddress2": "foo@bar.org"
    }
  }"""

  val clientSessionSchema =
    SchemaKey(
      "com.snowplowanalytics.snowplow",
      "client_session",
      "jsonschema",
      SchemaVer.Full(1, 0, 1)
    )

  val allPossibleTypesSchema =
    SchemaKey(
      "com.test",
      "all_possible_types",
      "jsonschema",
      SchemaVer.Full(1, 0, 0)
    )

  val clientSession = s"""{
    "schema": "${clientSessionSchema.toSchemaUri}",
    "data": {
      "sessionIndex": 1,
      "storageMechanism": "LOCAL_STORAGE",
      "firstEventId": "5c33fccf-6be5-4ce6-afb1-e34026a3ca75",
      "sessionId": "21c2a0dd-892d-42d1-b156-3a9d4e147eef",
      "previousSessionId": null,
      "userId": "20d631b8-7837-49df-a73e-6da73154e6fd"
    }
  }"""

  implicit class JsonFieldGetter(json: Json) {
    def field(f: String): Json =
      json.hcursor.downField(f).as[Json].toOption.get

    /** True if `json` is an array holding exactly the `expected` elements, with the same multiplicity, in any order */
    def hasElementsInAnyOrder(expected: Json*): Boolean =
      json.asArray.exists(actual => actual.size == expected.size && actual.diff(expected).isEmpty)
  }
}
