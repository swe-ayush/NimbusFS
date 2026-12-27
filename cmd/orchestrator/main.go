package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/swe-ayush/nimbusfs/pkg/pb"
	"github.com/swe-ayush/nimbusfs/services"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)
type UserVolumeRequest struct {
	VolumeID   string  `json:"volume_id"`
	VolumeName string  `json:"volume_name"`
	SizeGB     float64 `json:"size_gb"`
}

func main() {
	log.Println("Orchestrating Nimbus...")
	nodeAddr := os.Getenv("NODE_ADDR")
	if nodeAddr == "" {
		nodeAddr = "localhost:50051"
	}
	conn, err := grpc.NewClient(nodeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil{
		log.Fatalf("Orchestrator failed to connect to Storage pool : %v", err)
	}

	defer conn.Close()

	storageClient := pb.NewStorageServiceClient(conn)
	orchestratorMonitor := services.NewOrchestrator(storageClient)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	log.Printf("Orchestrator using storage node at %s", nodeAddr)
	
	orchestratorMonitor.StartCapacityMonitor(ctx, 5*time.Second)

	// keeps daemon running
	// select {}

	http.HandleFunc("/api/volumes", handleCreateLogicalVolume(orchestratorMonitor))
	httpAddr := os.Getenv("HTTP_ADDR")
	if httpAddr == "" {
		httpAddr = ":8080"
	}
	log.Printf("Control Plane API Gateway listening on %s", httpAddr)
	if err := http.ListenAndServe(httpAddr, nil); err != nil {
		log.Fatalf("HTTP Gateway failed to launch: %v", err)
	}

}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
}

// httpStatus maps the storage node's gRPC status to an HTTP one.
func httpStatus(err error) int {
	switch status.Code(err) {
	case codes.InvalidArgument:
		return http.StatusBadRequest
	case codes.AlreadyExists:
		return http.StatusConflict
	case codes.ResourceExhausted:
		return http.StatusInsufficientStorage
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

func handleCreateLogicalVolume(orchestrator *services.ClusterOrchestrator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method Not Allowed. Use POST.", http.StatusMethodNotAllowed)
			return
		}

		var req UserVolumeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid payload format", http.StatusBadRequest)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		log.Printf("[API HIT] Allocation requested for %q (%q) requiring %.2f GB", req.VolumeID, req.VolumeName, req.SizeGB)

		resp, err := orchestrator.AllocateVolume(ctx, &pb.CreateLogicalVolumeRequest{
			VolumeId:   req.VolumeID,
			VolumeName: req.VolumeName,
			SizeGb:     req.SizeGB,
		})
		if err != nil {
			writeJSON(w, httpStatus(err), map[string]string{
				"status": "failed",
				"error":  status.Convert(err).Message(),
			})
			return
		}

		writeJSON(w, http.StatusCreated, map[string]any{
			"status":       "success_allocated",
			"id":           req.VolumeID,
			"name":         req.VolumeName,
			"allocated_gb": req.SizeGB,
			"device_path":  resp.GetPath(),
			"node_message": resp.GetMessage(),
		})
	}
}
