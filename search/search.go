package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/typedapi/core/search"
	"github.com/elastic/go-elasticsearch/v9/typedapi/types"
)

type User struct {
	ID        int64  `json:"id"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
	Email     string `json:"email"`
}

func main() {
	cfg := elasticsearch.Config{
		APIKey: "TTA4Vlg1c0JBckdIcUpIdDNxN2g6dXZRWDZRUE1PZVpvcUlRcjduVXVRdw==",
		Addresses: []string{
			"http://localhost:9200",
		},
	}
	es, err := elasticsearch.NewTypedClient(cfg)
	if err != nil {
		log.Fatalf("Error creating client: %s", err)
	}
	res := es.Info()
	fmt.Println(res)

	searchResult, err := es.Search().
		Index("users").
		Request(&search.Request{
			Query: &types.Query{MatchAll: &types.MatchAllQuery{}},
		}).
		Do(context.TODO())
	if err != nil {
		log.Fatalf("Error getting response: %s", err)
	}
	for _, hit := range searchResult.Hits.Hits {
		fmt.Printf("Document ID: %s\n", *hit.Id_)

		// Pretty print the raw JSON
		var jsonData map[string]interface{}
		json.Unmarshal(hit.Source_, &jsonData)
		prettyJSON, _ := json.MarshalIndent(jsonData, "", "  ")
		fmt.Printf("Raw JSON:\n%s\n", string(prettyJSON))

		var user User
		if err := json.Unmarshal(hit.Source_, &user); err != nil {
			log.Printf("Error unmarshaling: %v", err)
		}
		fmt.Printf("User: %+v\n", user)
		fmt.Println("---")
	}
}
