package loadgen

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Prometheus asks for the API's own numbers, so that a mistake in the generator
// shows up as a difference. Nothing else may send payments during the run.
type Prometheus struct{ URL string }

// Confirmed is how many 202 replies all API copies have counted since they
// started. It is 0 before the first one.
func (p Prometheus) Confirmed(ctx context.Context) (int64, error) {
	n, err := p.query(ctx, `sum(paystorm_api_request_duration_seconds_count{code="202"})`)
	return int64(n), err
}

// Percentile is the API's own time to confirm, in milliseconds. It is worked out
// from wide buckets, so it is only a rough figure.
func (p Prometheus) Percentile(ctx context.Context, share float64, last time.Duration) (float64, error) {
	n, err := p.query(ctx, fmt.Sprintf(
		`histogram_quantile(%g, sum by (le) (increase(paystorm_api_request_duration_seconds_bucket{code="202"}[%ds])))`,
		share, int(last.Seconds())+1))
	return n * 1000, err
}

func (p Prometheus) query(ctx context.Context, promql string) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.URL+"/api/v1/query?query="+url.QueryEscape(promql), nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var reply struct {
		Data struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
		Error string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return 0, err
	}
	if reply.Error != "" {
		return 0, errors.New(reply.Error)
	}
	if len(reply.Data.Result) == 0 {
		return 0, errors.New("Prometheus has no data from the API")
	}
	text, _ := reply.Data.Result[0].Value[1].(string)
	return strconv.ParseFloat(text, 64)
}

// Comparison puts the two counts side by side.
type Comparison struct {
	API       int64   `json:"api_replies_202"`
	Generator int64   `json:"generator_replies_202"`
	Agrees    bool    `json:"agrees"`
	APIP50ms  float64 `json:"api_p50_ms"`
	APIP99ms  float64 `json:"api_p99_ms"`
}

// Compare checks the API's count against the generator's. They must be equal,
// except that the API may have confirmed payments whose reply was then lost.
func Compare(before, after int64, r Result) Comparison {
	c := Comparison{API: after - before, Generator: r.Replies202}
	extra := c.API - c.Generator
	c.Agrees = extra >= 0 && extra <= int64(r.Failures["no_reply"])
	return c
}
