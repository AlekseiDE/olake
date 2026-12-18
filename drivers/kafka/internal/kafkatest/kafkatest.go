// Package kafkatest gives each unit test its own topic on the Kafka broker the integration suites share.
package kafkatest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// Source gives each test its own topic on the shared broker, named by the test id. Cleanup also deletes the
// consumer group of that name, so a test reads its topic with that group.
var Source testhandler.Source = kafkaSource{}

var kafkaService = &testhandler.Service{
	Container: "kafkaJson",
	Port:      29092,
	Target:    "olake.kafka.start",
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		return admin(s, func(adm *kadm.Client) error {
			_, err := adm.ListBrokers(ctx)
			return err
		})
	},
}

type kafkaSource struct{}

func (kafkaSource) Service() *testhandler.Service {
	return kafkaService
}

// Create makes the test's topic with one partition, which keeps its messages in the order they were sent.
func (kafkaSource) Create(ctx context.Context, database string) error {
	return admin(kafkaService, func(adm *kadm.Client) error {
		created, err := adm.CreateTopic(ctx, 1, 1, nil, database)
		if err != nil {
			return err
		}
		return created.Err
	})
}

// Drop deletes the test's topic and its consumer group; a test may have made neither.
func (kafkaSource) Drop(ctx context.Context, database string) error {
	return admin(kafkaService, func(adm *kadm.Client) error {
		topics, err := adm.DeleteTopics(ctx, database)
		if err != nil {
			return err
		}
		if err := topics[database].Err; err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
			return err
		}
		groups, err := adm.DeleteGroups(ctx, database)
		if err != nil {
			return err
		}
		if err := groups[database].Err; err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			return err
		}
		return nil
	})
}

// admin runs use with an admin client of the broker, closed when use returns.
func admin(s *testhandler.Service, use func(*kadm.Client) error) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(s.Addr()))
	if err != nil {
		return err
	}
	defer client.Close()
	return use(kadm.NewClient(client))
}

// SchemaRegistry gives each test its own subject in the schema registry, named by the test id. Cleanup deletes
// the subject for good.
var SchemaRegistry testhandler.Source = schemaRegistrySource{}

var schemaRegistryService = &testhandler.Service{
	Container: "schema-registry",
	Port:      8081,
	Target:    "olake.kafka.start",
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		return registryRequest(ctx, s, http.MethodGet, "/subjects", nil, nil)
	},
}

type schemaRegistrySource struct{}

func (schemaRegistrySource) Service() *testhandler.Service {
	return schemaRegistryService
}

// Create makes nothing: the first schema registered under a subject makes it.
func (schemaRegistrySource) Create(context.Context, string) error {
	return nil
}

// Drop deletes the test's subject, first softly as the registry requires; a test may have registered nothing.
func (schemaRegistrySource) Drop(ctx context.Context, subject string) error {
	for _, query := range []string{"", "?permanent=true"} {
		err := registryRequest(ctx, schemaRegistryService, http.MethodDelete, "/subjects/"+subject+query, nil, nil)
		if errors.Is(err, errSubjectNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// RegisterSchema registers schema, of the registry's schemaType (AVRO or JSON), under the test's subject and
// returns the id the registry gave it.
func RegisterSchema(ctx context.Context, subject, schemaType, schema string) (uint32, error) {
	var registered struct {
		ID uint32 `json:"id"`
	}
	request := map[string]string{"schemaType": schemaType, "schema": schema}
	endpoint := "/subjects/" + subject + "/versions"
	if err := registryRequest(ctx, schemaRegistryService, http.MethodPost, endpoint, request, &registered); err != nil {
		return 0, err
	}
	return registered.ID, nil
}

// errSubjectNotFound is the registry's answer for a subject that has no schema.
var errSubjectNotFound = errors.New("subject not found")

// registryRequest sends body as JSON to the registry s and decodes its answer into response, when given.
func registryRequest(ctx context.Context, s *testhandler.Service, method, endpoint string, body, response any) error {
	var payload bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&payload).Encode(body); err != nil {
			return err
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, "http://"+s.Addr()+endpoint, &payload)
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	client := &http.Client{Timeout: time.Minute}
	resp, err := client.Do(request)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		answer, _ := io.ReadAll(resp.Body)
		if bytes.Contains(answer, []byte(`"error_code":40401`)) {
			return errSubjectNotFound
		}
		return fmt.Errorf("schema registry answered %s %s with status %d: %s", method, endpoint, resp.StatusCode, answer)
	}
	if response == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(response)
}
