package gtfsrt

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

var rodaliesLineSuffixRe = regexp.MustCompile(`(R(?:G1|L[1-4]|T[12]|1[1-7]|[1-8](?:N|S)?))$`)

// CanonicalTripUpdate represents a flattened stop-level GTFS-RT update ready for contract validation.
type CanonicalTripUpdate struct {
	EventID               string `json:"event_id"`
	EntityID              string `json:"entity_id"`
	TripID                string `json:"trip_id"`
	RouteID               string `json:"route_id"`
	StopID                string `json:"stop_id"`
	ArrivalDelaySeconds   int    `json:"arrival_delay_seconds"`
	DepartureDelaySeconds int    `json:"departure_delay_seconds"`
	ScheduleRelationship  string `json:"schedule_relationship"`
	FeedTimestamp         string `json:"feed_timestamp"`
	IngestedAt            string `json:"ingested_at"`
	SourceMode            string `json:"source_mode"`
}

// CanonicalServiceAlert represents a flattened GTFS-RT alert with UTF-8 sanitized text.
type CanonicalServiceAlert struct {
	AlertID           string  `json:"alert_id"`
	Provider          string  `json:"provider"`
	RouteID           string  `json:"route_id"`
	StopID            *string `json:"stop_id"`
	Cause             string  `json:"cause"`
	Severity          string  `json:"severity"`
	DescriptionText   string  `json:"description_text"`
	ActivePeriodStart string  `json:"active_period_start"`
	FeedTimestamp     string  `json:"feed_timestamp"`
	IngestedAt        string  `json:"ingested_at"`
}

// SanitizeWireString fixes two empirical Renfe GTFS-RT wire quirks:
//  1. Embedded ISO-8859-1 / CP1252 Spanish/Catalan accented bytes inside Protobuf string fields.
//  2. Trailing/leading ASCII whitespace padding on trip_id and route_id values.
func SanitizeWireString(raw []byte, trimSpaces bool) string {
	var out string
	if utf8.Valid(raw) {
		out = string(raw)
	} else {
		runes := make([]rune, 0, len(raw))
		for _, b := range raw {
			runes = append(runes, decodeCP1252Byte(b))
		}
		out = string(runes)
	}
	if trimSpaces {
		return strings.TrimSpace(out)
	}
	return out
}

func decodeCP1252Byte(b byte) rune {
	switch b {
	case 0x80:
		return '€'
	case 0x93:
		return '“'
	case 0x94:
		return '”'
	case 0x96:
		return '–'
	case 0x97:
		return '—'
	default:
		return rune(b) // ISO-8859-1 maps 0xA0..0xFF 1:1 to Unicode code points
	}
}

// ExtractRodaliesLine resolves the canonical Catalan line code (e.g. "R1", "R2S", "R3")
// from either GTFS route_id ("51T0001R1") or Renfe trip_id ("5115J28386R2S").
func ExtractRodaliesLine(routeID, tripID string) string {
	for _, candidate := range []string{strings.TrimSpace(routeID), strings.TrimSpace(tripID)} {
		if candidate == "" {
			continue
		}
		if matches := rodaliesLineSuffixRe.FindStringSubmatch(candidate); len(matches) == 2 {
			return matches[1]
		}
	}
	return strings.TrimSpace(routeID)
}

// ParseTripUpdatesFeed decodes a binary GTFS-RT v2.0 FeedMessage containing TripUpdate entities.
// If nucleoPrefix != "", only trips matching that Renfe núcleo (e.g. "51" for Catalonia) are emitted.
func ParseTripUpdatesFeed(buf []byte, nucleoPrefix string, now time.Time) ([]CanonicalTripUpdate, error) {
	if len(buf) == 0 {
		return nil, fmt.Errorf("empty GTFS-RT payload")
	}
	var headerTS uint64
	var rawEntities [][]byte

	rest := buf
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return nil, fmt.Errorf("invalid FeedMessage tag: %v", protowire.ParseError(n))
		}
		rest = rest[n:]

		switch {
		case num == 1 && typ == protowire.BytesType:
			hdrBytes, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil, fmt.Errorf("invalid FeedHeader bytes: %v", protowire.ParseError(m))
			}
			rest = rest[m:]
			headerTS = parseFeedHeaderTimestamp(hdrBytes)
		case num == 2 && typ == protowire.BytesType:
			entBytes, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil, fmt.Errorf("invalid FeedEntity bytes: %v", protowire.ParseError(m))
			}
			rest = rest[m:]
			rawEntities = append(rawEntities, entBytes)
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return nil, fmt.Errorf("invalid unknown field in FeedMessage: %v", protowire.ParseError(m))
			}
			rest = rest[m:]
		}
	}

	feedTime := now.UTC()
	if headerTS > 0 {
		feedTime = time.Unix(int64(headerTS), 0).UTC()
	}
	feedISO := feedTime.Format(time.RFC3339)
	ingestISO := now.UTC().Format(time.RFC3339)

	var results []CanonicalTripUpdate
	for _, entBytes := range rawEntities {
		updates := parseTripUpdateEntity(entBytes, nucleoPrefix, feedISO, ingestISO)
		results = append(results, updates...)
	}
	return results, nil
}

func parseFeedHeaderTimestamp(b []byte) uint64 {
	var ts uint64
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return ts
		}
		b = b[n:]
		if num == 3 && typ == protowire.VarintType {
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return ts
			}
			ts = v
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return ts
		}
		b = b[m:]
	}
	return ts
}

func parseTripUpdateEntity(b []byte, nucleoPrefix, feedISO, ingestISO string) []CanonicalTripUpdate {
	var entityID string
	var tuBytes []byte

	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil
			}
			entityID = SanitizeWireString(raw, true)
			b = b[m:]
		case num == 3 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil
			}
			tuBytes = raw
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return nil
			}
			b = b[m:]
		}
	}
	if len(tuBytes) == 0 {
		return nil
	}

	var tripID, routeID string
	tripSchedRel := "SCHEDULED"
	var tripLevelDelay int
	var stopSlices [][]byte

	rest := tuBytes
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return nil
		}
		rest = rest[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			tdBytes, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil
			}
			rest = rest[m:]
			tripID, routeID, tripSchedRel = parseTripDescriptor(tdBytes)
		case num == 2 && typ == protowire.BytesType:
			stuBytes, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil
			}
			rest = rest[m:]
			stopSlices = append(stopSlices, stuBytes)
		case num == 5 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return nil
			}
			rest = rest[m:]
			tripLevelDelay = int(int32(v))
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return nil
			}
			rest = rest[m:]
		}
	}

	if nucleoPrefix != "" && !strings.HasPrefix(tripID, nucleoPrefix) && !strings.HasPrefix(routeID, nucleoPrefix) {
		return nil
	}
	resolvedLine := ExtractRodaliesLine(routeID, tripID)

	var out []CanonicalTripUpdate
	for _, stu := range stopSlices {
		stopID, arrDelay, hasArr, depDelay, hasDep, stopSched := parseStopTimeUpdate(stu)
		if !hasArr && hasDep {
			arrDelay = depDelay
		} else if !hasArr {
			arrDelay = tripLevelDelay
		}
		if !hasDep {
			depDelay = arrDelay
		}
		sched := stopSched
		if tripSchedRel == "CANCELED" {
			sched = "CANCELED"
		}
		h := sha1.Sum([]byte(fmt.Sprintf("%s:%s:%s", tripID, stopID, feedISO)))
		eventID := "tu-" + hex.EncodeToString(h[:])[:12]
		out = append(out, CanonicalTripUpdate{
			EventID:               eventID,
			EntityID:              entityID,
			TripID:                tripID,
			RouteID:               resolvedLine,
			StopID:                stopID,
			ArrivalDelaySeconds:   arrDelay,
			DepartureDelaySeconds: depDelay,
			ScheduleRelationship:  sched,
			FeedTimestamp:         feedISO,
			IngestedAt:            ingestISO,
			SourceMode:            "live",
		})
	}
	return out
}

func parseTripDescriptor(b []byte) (tripID, routeID, schedRel string) {
	schedRel = "SCHEDULED"
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			tripID = SanitizeWireString(raw, true)
			b = b[m:]
		case num == 4 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return
			}
			if v == 3 {
				schedRel = "CANCELED"
			}
			b = b[m:]
		case num == 5 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			routeID = SanitizeWireString(raw, true)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return
			}
			b = b[m:]
		}
	}
	return
}

func parseStopTimeUpdate(b []byte) (stopID string, arrDelay int, hasArr bool, depDelay int, hasDep bool, sched string) {
	sched = "SCHEDULED"
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return
		}
		b = b[n:]
		switch {
		case num == 2 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			arrDelay, hasArr = parseStopTimeEventDelay(raw)
			b = b[m:]
		case num == 3 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			depDelay, hasDep = parseStopTimeEventDelay(raw)
			b = b[m:]
		case num == 4 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			stopID = SanitizeWireString(raw, true)
			b = b[m:]
		case num == 5 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return
			}
			switch v {
			case 1:
				sched = "SKIPPED"
			case 2:
				sched = "NO_DATA"
			}
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return
			}
			b = b[m:]
		}
	}
	return
}

func parseStopTimeEventDelay(b []byte) (int, bool) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, false
		}
		b = b[n:]
		if num == 1 && typ == protowire.VarintType {
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, false
			}
			return int(int32(v)), true
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return 0, false
		}
		b = b[m:]
	}
	return 0, false
}

// ParseAlertsFeed decodes a binary GTFS-RT v2.0 FeedMessage containing Alert entities,
// transcoding any embedded Latin-1/CP1252 Spanish/Catalan strings into valid UTF-8.
func ParseAlertsFeed(buf []byte, nucleoPrefix string, now time.Time) ([]CanonicalServiceAlert, error) {
	if len(buf) == 0 {
		return nil, fmt.Errorf("empty GTFS-RT alerts payload")
	}
	var headerTS uint64
	var rawEntities [][]byte

	rest := buf
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return nil, fmt.Errorf("invalid FeedMessage tag: %v", protowire.ParseError(n))
		}
		rest = rest[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			hdr, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil, fmt.Errorf("invalid FeedHeader: %v", protowire.ParseError(m))
			}
			rest = rest[m:]
			headerTS = parseFeedHeaderTimestamp(hdr)
		case num == 2 && typ == protowire.BytesType:
			ent, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return nil, fmt.Errorf("invalid FeedEntity: %v", protowire.ParseError(m))
			}
			rest = rest[m:]
			rawEntities = append(rawEntities, ent)
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return nil, fmt.Errorf("invalid field: %v", protowire.ParseError(m))
			}
			rest = rest[m:]
		}
	}

	feedTime := now.UTC()
	if headerTS > 0 {
		feedTime = time.Unix(int64(headerTS), 0).UTC()
	}
	feedISO := feedTime.Format(time.RFC3339)
	ingestISO := now.UTC().Format(time.RFC3339)

	var out []CanonicalServiceAlert
	for _, ent := range rawEntities {
		if alert, ok := parseAlertEntity(ent, nucleoPrefix, feedISO, ingestISO); ok {
			out = append(out, alert)
		}
	}
	return out, nil
}

func parseAlertEntity(b []byte, nucleoPrefix, feedISO, ingestISO string) (CanonicalServiceAlert, bool) {
	var entityID string
	var alertBytes []byte

	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return CanonicalServiceAlert{}, false
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return CanonicalServiceAlert{}, false
			}
			entityID = SanitizeWireString(raw, true)
			b = b[m:]
		case num == 5 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return CanonicalServiceAlert{}, false
			}
			alertBytes = raw
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return CanonicalServiceAlert{}, false
			}
			b = b[m:]
		}
	}
	if len(alertBytes) == 0 {
		return CanonicalServiceAlert{}, false
	}

	var matchedRoutes []string
	var firstStop string
	var activeStart uint64
	var headerTxt, descTxt string

	rest := alertBytes
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			break
		}
		rest = rest[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			tr, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				break
			}
			rest = rest[m:]
			if activeStart == 0 {
				activeStart = parseTimeRangeStart(tr)
			}
		case num == 5 && typ == protowire.BytesType:
			es, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				break
			}
			rest = rest[m:]
			rID, sID := parseEntitySelector(es)
			if rID != "" {
				matchedRoutes = append(matchedRoutes, rID)
			}
			if firstStop == "" && sID != "" {
				firstStop = sID
			}
		case num == 10 && typ == protowire.BytesType:
			ts, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				break
			}
			rest = rest[m:]
			headerTxt = parseTranslatedString(ts)
		case num == 11 && typ == protowire.BytesType:
			ts, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				break
			}
			rest = rest[m:]
			descTxt = parseTranslatedString(ts)
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				rest = nil
				break
			}
			rest = rest[m:]
		}
	}

	chosenRoute := ""
	for _, r := range matchedRoutes {
		if nucleoPrefix == "" || strings.HasPrefix(r, nucleoPrefix) {
			chosenRoute = ExtractRodaliesLine(r, "")
			break
		}
	}
	if nucleoPrefix != "" && chosenRoute == "" {
		return CanonicalServiceAlert{}, false
	}
	if chosenRoute == "" && len(matchedRoutes) > 0 {
		chosenRoute = matchedRoutes[0]
	}
	if chosenRoute == "" {
		chosenRoute = "R1"
	}

	body := strings.TrimSpace(descTxt)
	if body == "" {
		body = strings.TrimSpace(headerTxt)
	}
	if body == "" {
		body = "Avís operatiu a la xarxa de Rodalies"
	}

	startISO := feedISO
	if activeStart > 0 {
		startISO = time.Unix(int64(activeStart), 0).UTC().Format(time.RFC3339)
	}

	var stopPtr *string
	if firstStop != "" {
		stopPtr = &firstStop
	}

	cause := classifyCause(body)
	severity := classifySeverity(body)

	return CanonicalServiceAlert{
		AlertID:           entityID,
		Provider:          "RENFE_RODALIES",
		RouteID:           chosenRoute,
		StopID:            stopPtr,
		Cause:             cause,
		Severity:          severity,
		DescriptionText:   body,
		ActivePeriodStart: startISO,
		FeedTimestamp:     feedISO,
		IngestedAt:        ingestISO,
	}, true
}

func parseTimeRangeStart(b []byte) uint64 {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0
		}
		b = b[n:]
		if num == 1 && typ == protowire.VarintType {
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0
			}
			return v
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return 0
		}
		b = b[m:]
	}
	return 0
}

func parseEntitySelector(b []byte) (routeID, stopID string) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return
		}
		b = b[n:]
		switch {
		case num == 2 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			routeID = SanitizeWireString(raw, true)
			b = b[m:]
		case num == 5 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			stopID = SanitizeWireString(raw, true)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return
			}
			b = b[m:]
		}
	}
	return
}

func parseTranslatedString(b []byte) string {
	var best string
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return best
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			tr, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return best
			}
			b = b[m:]
			txt, lang := parseTranslation(tr)
			if txt != "" && (best == "" || strings.HasPrefix(strings.ToLower(lang), "ca") || strings.HasPrefix(strings.ToLower(lang), "es")) {
				best = txt
			}
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return best
		}
		b = b[m:]
	}
	return best
}

func parseTranslation(b []byte) (text, lang string) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			text = SanitizeWireString(raw, true)
			b = b[m:]
		case num == 2 && typ == protowire.BytesType:
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return
			}
			lang = SanitizeWireString(raw, true)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return
			}
			b = b[m:]
		}
	}
	return
}

func classifyCause(text string) string {
	lower := strings.ToLower(text)
	switch {
	case strings.Contains(lower, "meteorol") || strings.Contains(lower, "pluja") || strings.Contains(lower, "lluvia") || strings.Contains(lower, "temporal") || strings.Contains(lower, "vent"):
		return "WEATHER"
	case strings.Contains(lower, "vaga") || strings.Contains(lower, "huelga"):
		return "STRIKE"
	case strings.Contains(lower, "infraestructura") || strings.Contains(lower, "senyal") || strings.Contains(lower, "caten"):
		return "INFRASTRUCTURE"
	case strings.Contains(lower, "atropell") || strings.Contains(lower, "accident"):
		return "ACCIDENT"
	default:
		return "TECHNICAL_PROBLEM"
	}
}

func classifySeverity(text string) string {
	lower := strings.ToLower(text)
	switch {
	case strings.Contains(lower, "interromp") || strings.Contains(lower, "suspend") || strings.Contains(lower, "tallada"):
		return "SEVERE"
	case strings.Contains(lower, "demor") || strings.Contains(lower, "retard") || strings.Contains(lower, "retras"):
		return "WARNING"
	default:
		return "INFO"
	}
}
