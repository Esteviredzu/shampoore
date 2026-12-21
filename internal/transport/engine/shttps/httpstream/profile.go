package httpstream

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	mrand "math/rand/v2"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

type DownlinkMode string

const (
	DownlinkStream DownlinkMode = "stream"

	DownlinkChunkedPoll DownlinkMode = "chunked_poll"
)

type PlacementMode string

const (
	PlaceCookie PlacementMode = "cookie"
	PlaceBearer PlacementMode = "bearer"
	PlaceHeader PlacementMode = "header"
	PlaceQuery  PlacementMode = "query"

	PlaceMediaBrowser PlacementMode = "media_browser"
)

type CursorPlacement string

const (
	CursorQuery CursorPlacement = "query"

	CursorHeader CursorPlacement = "header"

	CursorNone CursorPlacement = "none"
)

const (
	defaultDownlinkPath = "/media/{id}"
	defaultUplinkPath   = "/api/progress"
	defaultCookieName   = "sid"
	defaultHeaderName   = "X-Session"
	defaultQueryName    = "sid"
	defaultAckHeader    = "X-Request-Id"
	cursorQueryParam    = "cursor"
	cursorHeaderName    = "X-HS-Cursor"
	payloadPlaceholder  = "{{PAYLOAD_B64}}"
)

type RequestSpec struct {
	Method       string              `json:"method,omitempty"`
	Paths        []string            `json:"paths,omitempty"`
	Query        map[string][]string `json:"query,omitempty"`
	Headers      map[string]string   `json:"headers,omitempty"`
	ContentType  string              `json:"content_type,omitempty"`
	BodyTemplate string              `json:"body_template,omitempty"`
	PayloadField string              `json:"payload_field,omitempty"`
}

type SessionPlacement struct {
	Mode PlacementMode `json:"mode"`
	Name string        `json:"name,omitempty"`

	Template string `json:"template,omitempty"`
}

type Padding struct {
	MinPad        int   `json:"min_pad,omitempty"`
	MaxPad        int   `json:"max_pad,omitempty"`
	TargetBuckets []int `json:"target_buckets,omitempty"`
}

type RangeChunk struct {
	Min    int `json:"min"`
	Max    int `json:"max"`
	Weight int `json:"weight,omitempty"`
}

type UplinkResponse struct {
	Status      int    `json:"status,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	Body        string `json:"body,omitempty"`
}

type DecoySpec struct {
	Paths       []string          `json:"paths,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
	IntervalMin time.Duration     `json:"interval_min,omitempty"`
	IntervalMax time.Duration     `json:"interval_max,omitempty"`

	Method string `json:"method,omitempty"`

	Query map[string][]string `json:"query,omitempty"`

	BodyTemplate string `json:"body_template,omitempty"`
	ContentType  string `json:"content_type,omitempty"`

	Once bool `json:"once,omitempty"`

	Delay time.Duration `json:"delay,omitempty"`

	WithToken bool `json:"with_token,omitempty"`
}

type MimicProfile struct {
	Name string `json:"name,omitempty"`

	DownlinkSpecs []RequestSpec `json:"downlink_specs,omitempty"`
	UplinkSpecs   []RequestSpec `json:"uplink_specs,omitempty"`

	SessionPlacement SessionPlacement `json:"session_placement,omitempty"`

	DownlinkMode      DownlinkMode `json:"downlink_mode,omitempty"`
	ImmediateOnUplink bool         `json:"immediate_on_uplink,omitempty"`

	MaxStreamDuration time.Duration `json:"max_stream_duration,omitempty"`
	MaxStreamBytes    int           `json:"max_stream_bytes,omitempty"`

	RangeSupport bool `json:"range_support,omitempty"`

	TargetChunkMin int           `json:"target_chunk_min,omitempty"`
	TargetChunkMax int           `json:"target_chunk_max,omitempty"`
	IdlePauseMin   time.Duration `json:"idle_pause_min,omitempty"`
	IdlePauseMax   time.Duration `json:"idle_pause_max,omitempty"`
	PollHold       time.Duration `json:"poll_hold,omitempty"`

	Padding Padding `json:"padding,omitempty"`

	UplinkBatchWindow   time.Duration `json:"uplink_batch_window,omitempty"`
	MaxUplinkBatchBytes int           `json:"max_uplink_batch_bytes,omitempty"`

	MaxUplinkInflight int `json:"max_uplink_inflight,omitempty"`

	ReorderTimeout time.Duration `json:"reorder_timeout,omitempty"`

	UplinkAttemptTimeout time.Duration `json:"uplink_attempt_timeout,omitempty"`

	NackHeader string `json:"nack_header,omitempty"`

	AckInterval time.Duration `json:"ack_interval,omitempty"`

	DownlinkReplayBytes int `json:"downlink_replay_bytes,omitempty"`

	DecoyRequests []DecoySpec `json:"decoy_requests,omitempty"`

	UTLSProfile string `json:"utls_profile,omitempty"`
	AckHeader   string `json:"ack_header,omitempty"`

	CursorPlacement CursorPlacement `json:"cursor_placement,omitempty"`

	RangeChunks []RangeChunk `json:"range_chunks,omitempty"`

	RangeTotalMin int `json:"range_total_min,omitempty"`
	RangeTotalMax int `json:"range_total_max,omitempty"`

	RangeGapMin time.Duration `json:"range_gap_min,omitempty"`
	RangeGapMax time.Duration `json:"range_gap_max,omitempty"`

	StreamContentType  string `json:"stream_content_type,omitempty"`
	StreamCacheControl string `json:"stream_cache_control,omitempty"`

	UplinkResponse UplinkResponse `json:"uplink_response,omitempty"`

	UplinkPipelining bool `json:"uplink_pipelining,omitempty"`

	MaxPlausibleUplinkBody int `json:"max_plausible_uplink_body,omitempty"`

	UplinkPadMin int `json:"uplink_pad_min,omitempty"`
	UplinkPadMax int `json:"uplink_pad_max,omitempty"`

	ForceHeaders map[string]string `json:"force_headers,omitempty"`

	MaxMediaRateBps int64 `json:"max_media_rate_bps,omitempty"`

	WireMagic string `json:"wire_magic,omitempty"`
}

func (p MimicProfile) Normalize() MimicProfile {
	out := p
	out.DownlinkSpecs = append([]RequestSpec(nil), p.DownlinkSpecs...)
	out.UplinkSpecs = append([]RequestSpec(nil), p.UplinkSpecs...)
	if out.DownlinkMode == "" {
		out.DownlinkMode = DownlinkStream
	}

	out.ImmediateOnUplink = true
	if out.UTLSProfile == "" {
		out.UTLSProfile = string(utlsdial.DefaultProfile)
	} else {
		out.UTLSProfile = string(utlsdial.NormalizeProfile(utlsdial.Profile(out.UTLSProfile)))
	}
	out.AckHeader = strings.TrimSpace(out.AckHeader)
	if out.AckHeader == "" {
		out.AckHeader = defaultAckHeader
	}
	if out.MaxStreamDuration <= 0 {
		out.MaxStreamDuration = 12 * time.Minute
	}
	if out.MaxStreamBytes <= 0 {
		out.MaxStreamBytes = 36 << 20
	}
	if out.TargetChunkMin <= 0 {
		out.TargetChunkMin = 16 << 10
	}
	if out.TargetChunkMax <= 0 {
		out.TargetChunkMax = 64 << 10
	}
	if out.TargetChunkMax < out.TargetChunkMin {
		out.TargetChunkMax = out.TargetChunkMin
	}
	if out.IdlePauseMin <= 0 {
		out.IdlePauseMin = 20 * time.Millisecond
	}
	if out.IdlePauseMax <= 0 {
		out.IdlePauseMax = 80 * time.Millisecond
	}
	if out.IdlePauseMax < out.IdlePauseMin {
		out.IdlePauseMax = out.IdlePauseMin
	}
	if out.PollHold <= 0 {
		out.PollHold = time.Second
	}
	if out.UplinkBatchWindow <= 0 {
		out.UplinkBatchWindow = 20 * time.Millisecond
	}
	if out.MaxUplinkBatchBytes <= 0 {
		out.MaxUplinkBatchBytes = 32 << 10
	}
	if out.MaxUplinkInflight <= 0 {
		out.MaxUplinkInflight = 1
	}
	if out.MaxUplinkInflight > 8 {
		out.MaxUplinkInflight = 8
	}
	out.NackHeader = strings.TrimSpace(out.NackHeader)
	if out.ReorderTimeout < 0 {
		out.ReorderTimeout = 0
	}
	if out.UplinkAttemptTimeout < 0 {
		out.UplinkAttemptTimeout = 0
	}
	if out.UplinkAttemptTimeout > 0 && out.ReorderTimeout > 0 &&
		out.UplinkAttemptTimeout >= out.ReorderTimeout/2 {

		out.UplinkAttemptTimeout = out.ReorderTimeout / 2
	}
	if out.Padding.MinPad < 0 {
		out.Padding.MinPad = 0
	}
	if out.Padding.MaxPad < out.Padding.MinPad {
		out.Padding.MaxPad = out.Padding.MinPad
	}
	if len(out.Padding.TargetBuckets) > 0 {
		buckets := append([]int(nil), out.Padding.TargetBuckets...)
		sort.Ints(buckets)
		uniq := buckets[:0]
		for _, b := range buckets {
			if b > 0 && (len(uniq) == 0 || uniq[len(uniq)-1] != b) {
				uniq = append(uniq, b)
			}
		}
		out.Padding.TargetBuckets = uniq
	}
	out.CursorPlacement = CursorPlacement(strings.ToLower(strings.TrimSpace(string(out.CursorPlacement))))
	if out.CursorPlacement == "" {
		out.CursorPlacement = CursorQuery
	}
	out.RangeChunks = normalizeRangeChunks(out.RangeChunks)
	if out.RangeTotalMin <= 0 {
		out.RangeTotalMin = out.MaxStreamBytes
	}
	if out.RangeTotalMax < out.RangeTotalMin {
		out.RangeTotalMax = out.RangeTotalMin
	}
	if out.RangeGapMin < 0 {
		out.RangeGapMin = 0
	}
	if out.RangeGapMax < out.RangeGapMin {
		out.RangeGapMax = out.RangeGapMin
	}
	out.StreamContentType = strings.TrimSpace(out.StreamContentType)
	out.StreamCacheControl = strings.TrimSpace(out.StreamCacheControl)
	out.UplinkResponse.ContentType = strings.TrimSpace(out.UplinkResponse.ContentType)
	if out.UplinkResponse.Status == 0 {
		out.UplinkResponse.Status = http.StatusOK
	}
	if out.MaxPlausibleUplinkBody < 0 {
		out.MaxPlausibleUplinkBody = 0
	}
	if out.MaxPlausibleUplinkBody > out.MaxUplinkBatchBytes {
		out.MaxPlausibleUplinkBody = out.MaxUplinkBatchBytes
	}
	if out.UplinkPadMin < 0 {
		out.UplinkPadMin = 0
	}
	if out.UplinkPadMax < out.UplinkPadMin {
		out.UplinkPadMax = out.UplinkPadMin
	}
	if len(out.ForceHeaders) > 0 {
		headers := make(map[string]string, len(out.ForceHeaders))
		for key, value := range out.ForceHeaders {
			key = strings.TrimSpace(key)
			if key == "" {
				continue
			}
			headers[http.CanonicalHeaderKey(key)] = strings.TrimSpace(value)
		}
		out.ForceHeaders = headers
	}
	if out.MaxMediaRateBps < 0 {
		out.MaxMediaRateBps = 0
	}
	out.WireMagic = normalizeWireMagic(out.WireMagic)
	if len(out.DecoyRequests) > 0 {
		decoys := make([]DecoySpec, len(out.DecoyRequests))
		for i, decoy := range out.DecoyRequests {
			decoy.Method = strings.ToUpper(strings.TrimSpace(decoy.Method))
			if decoy.Method == "" {
				decoy.Method = http.MethodGet
			}
			decoy.ContentType = strings.TrimSpace(decoy.ContentType)
			if decoy.IntervalMin < 0 {
				decoy.IntervalMin = 0
			}
			if decoy.IntervalMax < decoy.IntervalMin {
				decoy.IntervalMax = decoy.IntervalMin
			}
			if decoy.Delay < 0 {
				decoy.Delay = 0
			}
			decoys[i] = decoy
		}
		out.DecoyRequests = decoys
	}

	if len(out.DownlinkSpecs) == 0 {
		out.DownlinkSpecs = []RequestSpec{{
			Method:  http.MethodGet,
			Paths:   []string{defaultDownlinkPath},
			Headers: map[string]string{"Accept": "application/octet-stream"},
		}}
	}
	if len(out.UplinkSpecs) == 0 {
		out.UplinkSpecs = []RequestSpec{{
			Method:      http.MethodPost,
			Paths:       []string{defaultUplinkPath},
			ContentType: "application/octet-stream",
			Headers:     map[string]string{"Accept": "*/*"},
		}}
	}
	for i := range out.DownlinkSpecs {
		if strings.TrimSpace(out.DownlinkSpecs[i].Method) == "" {
			out.DownlinkSpecs[i].Method = http.MethodGet
		}
		out.DownlinkSpecs[i].Method = strings.ToUpper(strings.TrimSpace(out.DownlinkSpecs[i].Method))
	}
	if !out.RangeSupport {

		out.RangeSupport = true
		for _, spec := range out.DownlinkSpecs {
			if strings.TrimSpace(spec.Headers["Range"]) != "" {
				out.RangeSupport = false
				break
			}
		}
	}
	for i := range out.UplinkSpecs {
		if strings.TrimSpace(out.UplinkSpecs[i].Method) == "" {
			out.UplinkSpecs[i].Method = http.MethodPost
		}
		out.UplinkSpecs[i].Method = strings.ToUpper(strings.TrimSpace(out.UplinkSpecs[i].Method))
	}

	if out.SessionPlacement.Mode == "" {
		out.SessionPlacement.Mode = PlaceCookie
	}
	out.SessionPlacement.Name = strings.TrimSpace(out.SessionPlacement.Name)
	switch out.SessionPlacement.Mode {
	case PlaceCookie:
		if out.SessionPlacement.Name == "" {
			out.SessionPlacement.Name = defaultCookieName
		}
	case PlaceHeader:
		if out.SessionPlacement.Name == "" {
			out.SessionPlacement.Name = defaultHeaderName
		}
	case PlaceQuery:
		if out.SessionPlacement.Name == "" {
			out.SessionPlacement.Name = defaultQueryName
		}
	case PlaceMediaBrowser:

	case PlaceBearer:
		out.SessionPlacement.Name = ""
	}
	return out
}

func (p MimicProfile) Validate() error {
	switch p.DownlinkMode {
	case DownlinkStream, DownlinkChunkedPoll:
	default:
		return fmt.Errorf("httpstream: unsupported downlink mode %q", p.DownlinkMode)
	}
	switch p.SessionPlacement.Mode {
	case PlaceCookie, PlaceHeader, PlaceQuery:
		if strings.TrimSpace(p.SessionPlacement.Name) == "" {
			return fmt.Errorf("httpstream: session placement %q requires a name", p.SessionPlacement.Mode)
		}
		if p.SessionPlacement.Mode == PlaceQuery && p.SessionPlacement.Name == cursorQueryParam {
			return fmt.Errorf("httpstream: session placement query name %q conflicts with cursor", cursorQueryParam)
		}
	case PlaceMediaBrowser, PlaceBearer:
	default:
		return fmt.Errorf("httpstream: unsupported session placement %q", p.SessionPlacement.Mode)
	}
	switch p.CursorPlacement {
	case CursorQuery, CursorHeader, CursorNone:
	default:
		return fmt.Errorf("httpstream: unsupported cursor placement %q", p.CursorPlacement)
	}
	if p.CursorPlacement == CursorNone && p.DownlinkMode == DownlinkChunkedPoll {
		return errors.New("httpstream: chunked poll requires a cursor placement")
	}
	for i, chunk := range p.RangeChunks {
		if chunk.Min <= 0 || chunk.Max < chunk.Min {
			return fmt.Errorf("httpstream: range chunk %d has invalid bounds (%d..%d)", i, chunk.Min, chunk.Max)
		}
	}
	if p.RangeTotalMin <= 0 || p.RangeTotalMax < p.RangeTotalMin {
		return fmt.Errorf("httpstream: invalid range total bounds (%d..%d)", p.RangeTotalMin, p.RangeTotalMax)
	}
	if p.RangeGapMin < 0 || p.RangeGapMax < p.RangeGapMin {
		return fmt.Errorf("httpstream: invalid range gap bounds (%s..%s)", p.RangeGapMin, p.RangeGapMax)
	}
	if p.UplinkPadMin < 0 || p.UplinkPadMax < p.UplinkPadMin {
		return fmt.Errorf("httpstream: invalid uplink padding bounds (%d..%d)", p.UplinkPadMin, p.UplinkPadMax)
	}
	if p.UplinkResponse.Status < 200 || p.UplinkResponse.Status > 299 {
		return fmt.Errorf("httpstream: uplink response status %d is not a success", p.UplinkResponse.Status)
	}
	if p.MaxPlausibleUplinkBody < 0 || p.MaxPlausibleUplinkBody > p.MaxUplinkBatchBytes {
		return fmt.Errorf("httpstream: max plausible uplink body %d is out of range", p.MaxPlausibleUplinkBody)
	}
	if p.MaxMediaRateBps < 0 {
		return fmt.Errorf("httpstream: negative media rate cap %d", p.MaxMediaRateBps)
	}
	if p.WireMagic != "" && len(p.WireMagic) != 4 {
		return fmt.Errorf("httpstream: wire magic %q must be exactly 4 bytes", p.WireMagic)
	}
	if p.ReorderTimeout < 0 {
		return fmt.Errorf("httpstream: negative reorder timeout %s", p.ReorderTimeout)
	}
	if p.UplinkAttemptTimeout < 0 {
		return fmt.Errorf("httpstream: negative uplink attempt timeout %s", p.UplinkAttemptTimeout)
	}
	if p.UplinkAttemptTimeout > 0 && p.ReorderTimeout > 0 && p.UplinkAttemptTimeout >= p.ReorderTimeout {
		return fmt.Errorf("httpstream: uplink attempt timeout %s must be below the reorder timeout %s",
			p.UplinkAttemptTimeout, p.ReorderTimeout)
	}
	if p.NackHeader != "" && strings.EqualFold(p.NackHeader, p.AckHeader) {
		return fmt.Errorf("httpstream: nack header %q must differ from the ack header", p.NackHeader)
	}
	if len(p.DownlinkSpecs) == 0 {
		return errors.New("httpstream: at least one downlink spec is required")
	}
	if len(p.UplinkSpecs) == 0 {
		return errors.New("httpstream: at least one uplink spec is required")
	}
	for i, spec := range p.DownlinkSpecs {
		if err := spec.validate(http.MethodGet); err != nil {
			return fmt.Errorf("httpstream: downlink spec %d: %w", i, err)
		}
	}
	for i, spec := range p.UplinkSpecs {
		if err := spec.validateUplink(); err != nil {
			return fmt.Errorf("httpstream: uplink spec %d: %w", i, err)
		}
	}
	if p.TargetChunkMin <= 0 || p.TargetChunkMax < p.TargetChunkMin {
		return fmt.Errorf("httpstream: invalid chunk bounds (%d..%d)", p.TargetChunkMin, p.TargetChunkMax)
	}
	if p.IdlePauseMin < 0 || p.IdlePauseMax < p.IdlePauseMin {
		return fmt.Errorf("httpstream: invalid idle pause bounds (%s..%s)", p.IdlePauseMin, p.IdlePauseMax)
	}
	if p.Padding.MinPad < 0 || p.Padding.MaxPad < p.Padding.MinPad {
		return fmt.Errorf("httpstream: invalid padding bounds (%d..%d)", p.Padding.MinPad, p.Padding.MaxPad)
	}
	for _, bucket := range p.Padding.TargetBuckets {
		if bucket <= 0 {
			return fmt.Errorf("httpstream: invalid padding bucket %d", bucket)
		}
	}
	if p.MaxStreamBytes <= 0 || p.MaxStreamDuration <= 0 {
		return errors.New("httpstream: stream limits must be positive")
	}
	if p.MaxUplinkBatchBytes <= frameHeaderSize {
		return fmt.Errorf("httpstream: max uplink batch bytes %d is too small", p.MaxUplinkBatchBytes)
	}
	if p.UplinkBatchWindow < 0 {
		return errors.New("httpstream: uplink batch window must not be negative")
	}
	return nil
}

func (s RequestSpec) validateUplink() error {
	if err := s.validate(""); err != nil {
		return err
	}
	switch strings.ToUpper(strings.TrimSpace(s.Method)) {
	case http.MethodPost, http.MethodPut:
		return nil
	default:
		return fmt.Errorf("method %q is not allowed for uplink requests", s.Method)
	}
}

func (s RequestSpec) validate(requiredMethod string) error {
	if strings.TrimSpace(s.Method) == "" {
		return errors.New("method is required")
	}
	if requiredMethod != "" && !strings.EqualFold(s.Method, requiredMethod) {
		return fmt.Errorf("method %q is not allowed", s.Method)
	}
	if len(s.Paths) == 0 {
		return errors.New("at least one path is required")
	}
	for _, path := range s.Paths {
		if strings.TrimSpace(path) == "" {
			return errors.New("path must not be blank")
		}
	}
	if s.BodyTemplate != "" && strings.TrimSpace(s.ContentType) == "" {
		return errors.New("content_type is required for wrapped bodies")
	}
	return nil
}

type PlaceholderValues struct {
	ID     string
	Seq    uint64
	Rand   string
	Cursor uint64

	Item string

	Device string

	Tag string

	Browser string

	User string

	Offset int64
	End    int64
	Total  int64
}

func ExpandTemplate(tmpl string, v PlaceholderValues) string {
	if tmpl == "" {
		return tmpl
	}
	if v.ID == "" {
		v.ID = randomHex(6)
	}
	if v.Rand == "" {
		v.Rand = randomHex(8)
	}
	replacer := strings.NewReplacer(
		"{id}", url.PathEscape(v.ID),
		"{seq}", strconv.FormatUint(v.Seq, 10),
		"{rand}", v.Rand,
		"{cursor}", strconv.FormatUint(v.Cursor, 10),
		"{item}", url.PathEscape(v.Item),
		"{browser}", url.QueryEscape(v.Browser),
		"{user}", url.PathEscape(v.User),
		"{device}", url.PathEscape(v.Device),
		"{tag}", url.QueryEscape(v.Tag),
		"{offset}", strconv.FormatInt(v.Offset, 10),
		"{end}", strconv.FormatInt(v.End, 10),
		"{total}", strconv.FormatInt(v.Total, 10),
	)
	return replacer.Replace(tmpl)
}

func (p Padding) PadLen(size int) int {
	if len(p.TargetBuckets) > 0 {
		for _, bucket := range p.TargetBuckets {
			if bucket >= size {
				return bucket - size
			}
		}
	}
	if p.MaxPad <= 0 {
		return 0
	}
	return stealth.NewPacketShaper(stealth.SizeProfile{
		MinBytes:        size + p.MinPad,
		SmallPadMax:     p.MaxPad,
		LargePadMax:     p.MaxPad,
		TargetMeanBytes: size + 1,
	}).PadLen(size)
}

func (spec RequestSpec) WrapUplinkBody(frame []byte) (string, []byte, error) {
	contentType := strings.TrimSpace(spec.ContentType)
	if spec.BodyTemplate == "" {
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		return contentType, frame, nil
	}
	form := strings.Contains(strings.ToLower(contentType), "x-www-form-urlencoded")
	if contentType == "" {
		form = !strings.HasPrefix(strings.TrimSpace(spec.BodyTemplate), "{")
	}
	encoded := base64.StdEncoding.EncodeToString(frame)
	if form {
		encoded = url.QueryEscape(base64.RawURLEncoding.EncodeToString(frame))
	}
	body := strings.ReplaceAll(spec.BodyTemplate, payloadPlaceholder, encoded)
	if contentType == "" {
		if form {
			contentType = "application/x-www-form-urlencoded"
		} else {
			contentType = "application/json"
		}
	}
	return contentType, []byte(body), nil
}

func (p MimicProfile) UnwrapUplinkBody(contentType string, body []byte) ([]byte, error) {
	if len(body) == 0 {
		return nil, errors.New("httpstream: empty uplink body")
	}
	if _, err := decodeFrameMagic(p.frameMagicBytes(), body, p.maxWireFrame()); err == nil {
		return body, nil
	}

	fields := p.payloadFields()
	magic := p.frameMagicBytes()
	mediaType := strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
	switch {
	case strings.Contains(mediaType, "json"), strings.HasPrefix(strings.TrimSpace(string(body)), "{"):
		return unwrapJSON(body, fields, magic)
	case strings.Contains(mediaType, "x-www-form-urlencoded"):
		return unwrapForm(body, fields, magic)
	}
	return nil, errors.New("httpstream: unrecognised uplink body")
}

func (p MimicProfile) payloadFields() []string {
	seen := map[string]struct{}{}
	var fields []string
	add := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		fields = append(fields, name)
	}
	add("data")
	for _, spec := range p.UplinkSpecs {
		add(spec.PayloadField)
	}
	return fields
}

func unwrapJSON(body []byte, fields []string, magic [4]byte) ([]byte, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, fmt.Errorf("httpstream: parse json body: %w", err)
	}
	for _, field := range fields {
		value, ok := obj[field]
		if !ok {
			continue
		}
		var s string
		if err := json.Unmarshal(value, &s); err != nil {
			continue
		}
		if raw, ok := decodeBase64FrameWithMagic(s, magic); ok {
			return raw, nil
		}
	}
	for _, value := range obj {
		var s string
		if err := json.Unmarshal(value, &s); err != nil {
			continue
		}
		if raw, ok := decodeBase64FrameWithMagic(s, magic); ok {
			return raw, nil
		}
	}
	return nil, errors.New("httpstream: json body does not contain a frame")
}

func unwrapForm(body []byte, fields []string, magic [4]byte) ([]byte, error) {
	values, err := url.ParseQuery(string(body))
	if err != nil {
		return nil, fmt.Errorf("httpstream: parse form body: %w", err)
	}
	for _, field := range fields {
		for _, value := range values[field] {
			if raw, ok := decodeBase64FrameWithMagic(value, magic); ok {
				return raw, nil
			}
		}
	}
	for _, list := range values {
		for _, value := range list {
			if raw, ok := decodeBase64FrameWithMagic(value, magic); ok {
				return raw, nil
			}
		}
	}
	return nil, errors.New("httpstream: form body does not contain a frame")
}

func decodeBase64Frame(value string) ([]byte, bool) {
	return decodeBase64FrameWithMagic(value, frameMagic)
}

func decodeBase64FrameWithMagic(value string, magic [4]byte) ([]byte, bool) {
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding,
	} {
		raw, err := enc.DecodeString(value)
		if err != nil {
			continue
		}
		if _, err := decodeFrameMagic(magic, raw, 1<<30); err == nil {
			return raw, true
		}
	}
	return nil, false
}

func (p MimicProfile) frameMagicBytes() [4]byte {
	if len(p.WireMagic) == 4 {
		return [4]byte{p.WireMagic[0], p.WireMagic[1], p.WireMagic[2], p.WireMagic[3]}
	}
	return frameMagic
}

func (p MimicProfile) maxWireFrame() int {
	maxSize := frameHeaderSize + p.MaxUplinkBatchBytes + 4096
	if p.Padding.MaxPad > 0 {
		maxSize += p.Padding.MaxPad
	}
	if len(p.Padding.TargetBuckets) > 0 {
		maxSize += p.Padding.TargetBuckets[len(p.Padding.TargetBuckets)-1]
	}
	if p.UplinkPadMax > 0 {
		maxSize += p.UplinkPadMax
	}
	if maxSize < 64<<10 {
		maxSize = 64 << 10
	}
	return maxSize
}

func (p MimicProfile) nextSpec(specs []RequestSpec) (RequestSpec, string) {
	if len(specs) == 0 {
		return RequestSpec{}, ""
	}
	spec := specs[mrand.IntN(len(specs))]
	if len(spec.Paths) == 0 {
		return spec, ""
	}
	return spec, spec.Paths[mrand.IntN(len(spec.Paths))]
}

func normalizeRangeChunks(chunks []RangeChunk) []RangeChunk {
	if len(chunks) == 0 {
		return nil
	}
	out := make([]RangeChunk, 0, len(chunks))
	for _, chunk := range chunks {
		if chunk.Min <= 0 {
			continue
		}
		if chunk.Max < chunk.Min {
			chunk.Max = chunk.Min
		}
		if chunk.Weight <= 0 {
			chunk.Weight = 1
		}
		out = append(out, chunk)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeWireMagic(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	cleaned := make([]byte, 0, 4)
	for i := 0; i < len(value) && len(cleaned) < 4; i++ {
		c := value[i]
		if c < 0x21 || c > 0x7e {
			continue
		}
		cleaned = append(cleaned, c)
	}
	if len(cleaned) != 4 {
		return ""
	}
	return string(cleaned)
}

func (m MimicProfile) NextRangeChunk() int {
	if len(m.RangeChunks) == 0 {
		return m.MaxStreamBytes
	}
	total := 0
	for _, chunk := range m.RangeChunks {
		total += chunk.Weight
	}
	if total <= 0 {
		return m.RangeChunks[0].Min
	}
	pick := mrand.IntN(total)
	for _, chunk := range m.RangeChunks {
		if pick < chunk.Weight {
			span := chunk.Max - chunk.Min
			if span <= 0 {
				return chunk.Min
			}
			return chunk.Min + mrand.IntN(span+1)
		}
		pick -= chunk.Weight
	}
	return m.RangeChunks[len(m.RangeChunks)-1].Max
}

func (m MimicProfile) NextRangeGap() time.Duration {
	if m.RangeGapMax <= m.RangeGapMin {
		return m.RangeGapMin
	}
	return m.RangeGapMin + time.Duration(mrand.Int64N(int64(m.RangeGapMax-m.RangeGapMin)+1))
}

func (m MimicProfile) NextRangeTotal() int64 {
	if m.RangeTotalMax <= m.RangeTotalMin {
		return int64(m.RangeTotalMin)
	}
	span := m.RangeTotalMax - m.RangeTotalMin
	return int64(m.RangeTotalMin + mrand.IntN(span+1))
}

func (m MimicProfile) UplinkPad(size int) int {
	if m.UplinkPadMax <= 0 || m.UplinkPadMax < m.UplinkPadMin {
		return 0
	}
	if size >= m.UplinkPadMax {
		return 0
	}
	limit := m.UplinkPadMax - size
	if limit <= 0 {
		return 0
	}
	span := limit
	if m.UplinkPadMin > size {
		floor := m.UplinkPadMin - size
		if span <= floor {
			return floor
		}
		return floor + mrand.IntN(span-floor+1)
	}
	return mrand.IntN(span + 1)
}

func (m MimicProfile) SplitUplinkFrame(payloadLen int) int {
	limit := m.MaxPlausibleUplinkBody
	if limit <= 0 || payloadLen <= limit {
		return 1
	}
	return (payloadLen + limit - 1) / limit
}
