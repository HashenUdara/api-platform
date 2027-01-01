/*
 *  Copyright (c) 2026, WSO2 LLC. (http://www.wso2.org) All Rights Reserved.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package publishers

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/moesif/moesifapi-go"
	"github.com/moesif/moesifapi-go/models"
)

const (
	defaultMoesifBaseURL        = "https://api.moesif.net"
	defaultMoesifQueueSize      = 10000
	defaultMoesifBatchSize      = 100
	defaultMoesifTimerWakeupSec = 3
	defaultMoesifHTTPTimeout    = 10 * time.Second
	defaultMoesifMaxConcurrency = 4
	maxPooledMoesifBufCap       = 2 * 1024 * 1024 // 2 MiB
	maxMoesifResponseDrainBytes = 4096
	moesifUserAgent             = "moesifapi-go/1.2.1"
)

var (
	moesifBufPool = sync.Pool{
		New: func() any {
			return new(bytes.Buffer)
		},
	}
	moesifGzipPool = sync.Pool{
		New: func() any {
			w, _ := gzip.NewWriterLevel(io.Discard, gzip.DefaultCompression)
			return w
		},
	}
)

// moesifBatchClient replaces moesifapi-go's unpooled gzip/HTTP batch sender while
// preserving the moesifapi.API interface contract. It avoids mutating global
// moesifapi.Config, pools gzip.Writer and bytes.Buffer instances, drains HTTP
// response bodies for keep-alive reuse, and bounds concurrent HTTP flushes.
type moesifBatchClient struct {
	appID      string
	batchURL   string
	batchSize  int
	interval   time.Duration
	httpClient *http.Client

	ch        chan []*models.EventModel
	flushCh   chan chan struct{}
	sem       chan struct{}
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	done      chan struct{}
}

func newMoesifBatchClient(appID, baseURL string, eventQueueSize, batchSize, timerWakeupSeconds int) *moesifBatchClient {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultMoesifBaseURL
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if eventQueueSize <= 0 {
		eventQueueSize = defaultMoesifQueueSize
	}
	if batchSize <= 0 {
		batchSize = defaultMoesifBatchSize
	}
	if timerWakeupSeconds <= 0 {
		timerWakeupSeconds = defaultMoesifTimerWakeupSec
	}

	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &moesifBatchClient{
		appID:      appID,
		batchURL:   baseURL + "/v1/events/batch",
		batchSize:  batchSize,
		interval:   time.Duration(timerWakeupSeconds) * time.Second,
		httpClient: &http.Client{Timeout: defaultMoesifHTTPTimeout, Transport: transport},
		ch:         make(chan []*models.EventModel, eventQueueSize),
		flushCh:    make(chan chan struct{}),
		sem:        make(chan struct{}, defaultMoesifMaxConcurrency),
		ctx:        ctx,
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	go c.start()
	return c
}

func (c *moesifBatchClient) start() {
	defer close(c.done)
	timer := time.NewTimer(c.interval)
	defer timer.Stop()

	buffer := make([]*models.EventModel, 0, c.batchSize)
	dispatch := func() {
		if len(buffer) == 0 {
			return
		}
		batch := make([]*models.EventModel, len(buffer))
		copy(batch, buffer)
		clear(buffer)
		buffer = buffer[:0]
		c.dispatchBatch(batch)
	}
	resetTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(c.interval)
	}

	for {
		select {
		case <-c.ctx.Done():
			dispatch()
			return
		case <-timer.C:
			dispatch()
			timer.Reset(c.interval)
		case events := <-c.ch:
			for _, ev := range events {
				buffer = append(buffer, ev)
				if len(buffer) >= c.batchSize {
					dispatch()
				}
			}
			resetTimer()
		case ack := <-c.flushCh:
			// Drain any batches already queued in c.ch before signaling completion.
		drain:
			for {
				select {
				case events := <-c.ch:
					for _, ev := range events {
						buffer = append(buffer, ev)
						if len(buffer) >= c.batchSize {
							dispatch()
						}
					}
				default:
					break drain
				}
			}
			dispatch()
			c.wg.Wait()
			resetTimer()
			close(ack)
		}
	}
}

func (c *moesifBatchClient) dispatchBatch(batch []*models.EventModel) {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.sem <- struct{}{}
		defer func() { <-c.sem }()
		c.sendBatch(batch)
	}()
}

func (c *moesifBatchClient) sendBatch(batch []*models.EventModel) {
	buf := moesifBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= maxPooledMoesifBufCap {
			buf.Reset()
			moesifBufPool.Put(buf)
		}
	}()

	gz := moesifGzipPool.Get().(*gzip.Writer)
	gz.Reset(buf)
	encErr := json.NewEncoder(gz).Encode(batch)
	closeErr := gz.Close()
	gz.Reset(io.Discard)
	moesifGzipPool.Put(gz)
	if encErr != nil {
		slog.Error("Failed to encode Moesif event batch", "error", encErr, "count", len(batch))
		return
	}
	if closeErr != nil {
		slog.Error("Failed to finalize gzip Moesif event batch", "error", closeErr, "count", len(batch))
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), defaultMoesifHTTPTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.batchURL, bytes.NewReader(buf.Bytes()))
	if err != nil {
		slog.Error("Failed to create Moesif HTTP request", "error", err)
		return
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Moesif-Application-Id", c.appID)
	req.Header.Set("User-Agent", moesifUserAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		slog.Error("Moesif API request error", "path", "/v1/events/batch", "error", err)
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxMoesifResponseDrainBytes))
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		slog.Error("Moesif API returned non-2xx status", "status", resp.StatusCode, "count", len(batch))
	}
}

func (c *moesifBatchClient) QueueEvent(e *models.EventModel) error {
	return c.QueueEvents([]*models.EventModel{e})
}

func (c *moesifBatchClient) QueueEvents(e []*models.EventModel) error {
	if len(e) == 0 {
		return nil
	}
	select {
	case c.ch <- e:
		return nil
	default:
		return fmt.Errorf("Unable to send event, queue is full.  Use a larger queue size or create more workers.")
	}
}

func (c *moesifBatchClient) Flush() {
	ack := make(chan struct{})
	select {
	case c.flushCh <- ack:
		<-ack
	case <-c.done:
		c.wg.Wait()
	}
}

func (c *moesifBatchClient) Close() {
	c.closeOnce.Do(func() {
		c.Flush()
		c.cancel()
		<-c.done
		c.wg.Wait()
	})
}

func (c *moesifBatchClient) QueueUser(*models.UserModel) error                    { return nil }
func (c *moesifBatchClient) QueueUsers([]*models.UserModel) error                 { return nil }
func (c *moesifBatchClient) QueueCompany(*models.CompanyModel) error              { return nil }
func (c *moesifBatchClient) QueueCompanies([]*models.CompanyModel) error          { return nil }
func (c *moesifBatchClient) QueueSubscription(*models.SubscriptionModel) error    { return nil }
func (c *moesifBatchClient) QueueSubscriptions([]*models.SubscriptionModel) error { return nil }
func (c *moesifBatchClient) CreateEvent(*models.EventModel) (http.Header, error)  { return nil, nil }
func (c *moesifBatchClient) CreateEventsBatch([]*models.EventModel) (http.Header, error) {
	return nil, nil
}
func (c *moesifBatchClient) CreateEventSync(*models.EventModel) (int, http.Header, error) {
	return 0, nil, nil
}
func (c *moesifBatchClient) UpdateUser(*models.UserModel) error                         { return nil }
func (c *moesifBatchClient) UpdateUsersBatch([]*models.UserModel) error                 { return nil }
func (c *moesifBatchClient) GetAppConfig() (*http.Response, error)                      { return nil, nil }
func (c *moesifBatchClient) UpdateCompany(*models.CompanyModel) error                   { return nil }
func (c *moesifBatchClient) UpdateCompaniesBatch([]*models.CompanyModel) error          { return nil }
func (c *moesifBatchClient) UpdateSubscription(*models.SubscriptionModel) error         { return nil }
func (c *moesifBatchClient) UpdateSubscriptionsBatch([]*models.SubscriptionModel) error { return nil }
func (c *moesifBatchClient) GetGovernanceRules() (moesifapi.GovernanceRulesResponse, error) {
	return moesifapi.GovernanceRulesResponse{}, nil
}
func (c *moesifBatchClient) SetEventsHeaderCallback(string, func(string)) {}
