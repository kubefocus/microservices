// Copyright 2018 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"cloud.google.com/go/profiler"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"golang.org/x/net/context"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/shippingservice/genproto"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	gm "google.golang.org/grpc/metadata"
)

const (
	defaultPort = "50051"
)

var log *logrus.Logger
var numItemsForFreeShipping int
var priceThresholdForFreeShipping pb.Money
var productCatalogSvcAddr string
var productCatalogSvcConn *grpc.ClientConn

func init() {
	log = logrus.New()
	log.SetReportCaller(true)
	log.Level = logrus.DebugLevel
	log.Formatter = &logrus.JSONFormatter{
		FieldMap: logrus.FieldMap{
			logrus.FieldKeyTime:  "timestamp",
			logrus.FieldKeyLevel: "severity",
			logrus.FieldKeyMsg:   "message",
		},
		TimestampFormat: time.RFC3339Nano,
	}
	log.Out = os.Stdout
}

func main() {
	if os.Getenv("DISABLE_TRACING") == "" {
		log.Info("Tracing enabled, but temporarily unavailable")
		log.Info("See https://github.com/GoogleCloudPlatform/microservices-demo/issues/422 for more info.")
		go initTracing()
	} else {
		log.Info("Tracing disabled.")
	}

	if os.Getenv("DISABLE_PROFILER") == "" {
		log.Info("Profiling enabled.")
		go initProfiling("shippingservice", "1.0.0")
	} else {
		log.Info("Profiling disabled.")
	}

	freeShipItemNum := os.Getenv("NUM_ITEMS_FOR_FREE_SHIPPING")
	freeShipCostThreshold := os.Getenv("PRICE_FOR_FREE_SHIPPING")
	if freeShipItemNum == "" && freeShipCostThreshold == "" {
		log.Info("No Free shipping")
		numItemsForFreeShipping = -1
		priceThresholdForFreeShipping = pb.Money{
			CurrencyCode: "USD",
			Units:        -1,
			Nanos:        0,
		}
	} else {
		var err error
		log.Infof("Free shipping enabled. %s", freeShipItemNum)
		if freeShipItemNum != "" {
			numItemsForFreeShipping, err = strconv.Atoi(freeShipItemNum)
			if err != nil {
				log.WithField("error", err).Info("Invalid number specified for number of items for free shipping")
				numItemsForFreeShipping = -1
			}
			log.Infof("Number of items for free shipping %d", numItemsForFreeShipping)
		} else if freeShipCostThreshold == "" {
			floatPriceForFreeShip, err := strconv.ParseFloat(freeShipCostThreshold, 64)
			var intPriceForFreeShip int64
			if err != nil {
				log.WithField("error", err).Info("Invalid total price specified for threshold for free shipping")
				numItemsForFreeShipping = -1
				priceThresholdForFreeShipping = pb.Money{
					CurrencyCode: "USD",
					Units:        -1,
					Nanos:        0,
				}
			} else {
				intPriceForFreeShip = int64(floatPriceForFreeShip * 1000000000)

				priceThresholdForFreeShipping = pb.Money{
					CurrencyCode: "USD",
					Units:        intPriceForFreeShip / 1000000000,
					Nanos:        int32(intPriceForFreeShip % 1000000000),
				}
			}
			log.Infof("Price for free shipping %s, %f, %d, %+v", freeShipCostThreshold, floatPriceForFreeShip, intPriceForFreeShip, priceThresholdForFreeShipping)
		}
	}

	mustMapEnv(&productCatalogSvcAddr, "PRODUCT_CATALOG_SERVICE_ADDR")
	// ctx := context.Background()
	// mustConnGRPC(ctx, &productCatalogSvcConn, productCatalogSvcAddr)
	port := defaultPort
	if value, ok := os.LookupEnv("PORT"); ok {
		port = value
	}
	port = fmt.Sprintf(":%s", port)

	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	var srv *grpc.Server
	if os.Getenv("DISABLE_STATS") == "" {
		log.Info("Stats enabled, but temporarily unavailable")
		srv = grpc.NewServer()
	} else {
		log.Info("Stats disabled.")
		srv = grpc.NewServer()
	}
	svc := &server{}
	pb.RegisterShippingServiceServer(srv, svc)
	healthpb.RegisterHealthServer(srv, svc)
	log.Infof("Shipping Service listening on port %s", port)

	// Register reflection service on gRPC server.
	reflection.Register(srv)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

// server controls RPC service responses.
type server struct{}

// Check is for health checking.
func (s *server) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func (s *server) Watch(req *healthpb.HealthCheckRequest, ws healthpb.Health_WatchServer) error {
	return status.Errorf(codes.Unimplemented, "health check via Watch not implemented")
}

// GetQuote produces a shipping quote (cost) in USD.
func (s *server) GetQuote(ctx context.Context, in *pb.GetQuoteRequest) (*pb.GetQuoteResponse, error) {
	log.Info("[GetQuote] received request")
	defer log.Info("[GetQuote] completed request")

	items := in.GetItems()
	var numItems int = 0
	for _, item := range items {
		numItems = numItems + int(item.Quantity)
	}

	md, ok := gm.FromIncomingContext(ctx)
	log.Debugf("[GetQuote] metadata is %v; present %v", md, ok)
	if ok {
		value := md.Get("X-forwarded-Host")
		log.Debugf("[GetQuote] X-forwarded-Host value in metadata is %v; X-forwarded-Host is %s", value, value[0])
	}

	// 1. Generate a quote based on the total number of items to be shipped.
	quote := CreateQuoteFromCount(numItems)

	/*
		var totalPrice pb.Money
		for _, item := range items {
			resp, err := pb.NewProductCatalogServiceClient(productCatalogSvcConn).GetProduct(ctx, &pb.GetProductRequest{Id: item.GetProductId()})
			if err != nil {
				log.Error("[GetQuote] Failed to fetch product details from productcatalogservice")
				continue
			}
			totalPrice.CurrencyCode = resp.PriceUsd.GetCurrencyCode()
			totalPrice.Nanos += resp.PriceUsd.Nanos
			totalPrice.Units += resp.PriceUsd.Units
			if totalPrice.Nanos > 1000000000 {
				totalPrice.Units += 1
				totalPrice.Nanos -= 1000000000
			}
		}

		quote := CalculateQuoteFromPrice(totalPrice)
	*/

	// 2. Generate a response.
	return &pb.GetQuoteResponse{
		CostUsd: &pb.Money{
			CurrencyCode: "USD",
			Units:        int64(quote.Dollars),
			Nanos:        int32(quote.Cents * 10000000)},
	}, nil

}

// ShipOrder mocks that the requested items will be shipped.
// It supplies a tracking ID for notional lookup of shipment delivery status.
func (s *server) ShipOrder(ctx context.Context, in *pb.ShipOrderRequest) (*pb.ShipOrderResponse, error) {
	log.Info("[ShipOrder] received request")
	defer log.Info("[ShipOrder] completed request")
	// 1. Create a Tracking ID
	baseAddress := fmt.Sprintf("%s, %s, %s", in.Address.StreetAddress, in.Address.City, in.Address.State)
	id := CreateTrackingId(baseAddress)

	// 2. Generate a response.
	return &pb.ShipOrderResponse{
		TrackingId: id,
	}, nil
}

func initStats() {
	//TODO(arbrown) Implement OpenTelemetry stats
}

func initTracing() {
	// TODO(arbrown) Implement OpenTelemetry tracing
}

func initProfiling(service, version string) {
	// TODO(ahmetb) this method is duplicated in other microservices using Go
	// since they are not sharing packages.
	for i := 1; i <= 3; i++ {
		if err := profiler.Start(profiler.Config{
			Service:        service,
			ServiceVersion: version,
			// ProjectID must be set if not running on GCP.
			// ProjectID: "my-project",
		}); err != nil {
			log.Warnf("failed to start profiler: %+v", err)
		} else {
			log.Info("started Stackdriver profiler")
			return
		}
		d := time.Second * 10 * time.Duration(i)
		log.Infof("sleeping %v to retry initializing Stackdriver profiler", d)
		time.Sleep(d)
	}
	log.Warn("could not initialize Stackdriver profiler after retrying, giving up")
}

func mustMapEnv(target *string, envKey string) {
	v := os.Getenv(envKey)
	if v == "" {
		panic(fmt.Sprintf("environment variable %q not set", envKey))
	}
	*target = v
}

func mustConnGRPC(ctx context.Context, conn **grpc.ClientConn, addr string) {
	var err error
	ctx, cancel := context.WithTimeout(ctx, time.Second*3)
	defer cancel()
	*conn, err = grpc.DialContext(ctx, addr,
		grpc.WithInsecure(),
		grpc.WithUnaryInterceptor(otelgrpc.UnaryClientInterceptor()),
		grpc.WithStreamInterceptor(otelgrpc.StreamClientInterceptor()))
	if err != nil {
		panic(errors.Wrapf(err, "grpc: failed to connect %s", addr))
	}
}
