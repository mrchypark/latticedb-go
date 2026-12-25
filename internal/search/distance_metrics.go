package search

import (
	"context"
	"fmt"
	"math"
)

// CosineSimilarity computes the cosine similarity dot(a,b) / (||a|| * ||b||)
// using four float64 accumulators for precision. Zero-norm vectors yield 0.
func CosineSimilarity(left, right []float32) (float64, error) {
	if len(left) != len(right) {
		return 0, fmt.Errorf("vector length mismatch: %d != %d", len(left), len(right))
	}
	var dot0, dot1, dot2, dot3 float64
	var normA0, normA1, normA2, normA3 float64
	var normB0, normB1, normB2, normB3 float64
	i := 0
	for ; i+3 < len(left); i += 4 {
		a0, b0 := float64(left[i]), float64(right[i])
		dot0 += a0 * b0
		normA0 += a0 * a0
		normB0 += b0 * b0

		a1, b1 := float64(left[i+1]), float64(right[i+1])
		dot1 += a1 * b1
		normA1 += a1 * a1
		normB1 += b1 * b1

		a2, b2 := float64(left[i+2]), float64(right[i+2])
		dot2 += a2 * b2
		normA2 += a2 * a2
		normB2 += b2 * b2

		a3, b3 := float64(left[i+3]), float64(right[i+3])
		dot3 += a3 * b3
		normA3 += a3 * a3
		normB3 += b3 * b3
	}
	dot := (dot0 + dot1) + (dot2 + dot3)
	normA := (normA0 + normA1) + (normA2 + normA3)
	normB := (normB0 + normB1) + (normB2 + normB3)
	for ; i < len(left); i++ {
		a, b := float64(left[i]), float64(right[i])
		dot += a * b
		normA += a * a
		normB += b * b
	}
	if normA == 0 || normB == 0 {
		return 0, nil
	}
	sim := dot / (math.Sqrt(normA) * math.Sqrt(normB))
	if sim > 1 {
		sim = 1
	} else if sim < -1 {
		sim = -1
	}
	return sim, nil
}

// CosineDistance returns 1 - CosineSimilarity(left, right) in [0, 2].
// Smaller values indicate closer vectors.
func CosineDistance(left, right []float32) (float64, error) {
	sim, err := CosineSimilarity(left, right)
	if err != nil {
		return 0, err
	}
	dist := 1.0 - sim
	if dist < 0 {
		dist = 0
	}
	return dist, nil
}

// DotProductDistance returns -dot(left, right) so smaller values indicate
// higher similarity (consistent with L2 and Cosine distance ordering).
func DotProductDistance(left, right []float32) (float64, error) {
	if len(left) != len(right) {
		return 0, fmt.Errorf("vector length mismatch: %d != %d", len(left), len(right))
	}
	var dot0, dot1, dot2, dot3 float64
	i := 0
	for ; i+3 < len(left); i += 4 {
		dot0 += float64(left[i]) * float64(right[i])
		dot1 += float64(left[i+1]) * float64(right[i+1])
		dot2 += float64(left[i+2]) * float64(right[i+2])
		dot3 += float64(left[i+3]) * float64(right[i+3])
	}
	dot := (dot0 + dot1) + (dot2 + dot3)
	for ; i < len(left); i++ {
		dot += float64(left[i]) * float64(right[i])
	}
	return -dot, nil
}

// MetricDistance computes distance for metric 0=L2, 1=Cosine, 2=DotProduct.
// For L2 it returns the Euclidean (non-squared) distance; callers that want
// squared L2 can call SquaredVectorDistance directly.
func MetricDistance(ctx context.Context, metric uint8, left, right []float32) (float64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	switch metric {
	case 0: // L2
		var sq float64
		var err error
		if len(left) < 256 || ctx == nil {
			sq, err = SquaredVectorDistance(left, right)
		} else {
			sq, err = SquaredVectorDistanceContext(ctx, left, right)
		}
		if err != nil {
			return 0, err
		}
		return math.Sqrt(sq), nil
	case 1: // Cosine
		return CosineDistance(left, right)
	case 2: // DotProduct
		return DotProductDistance(left, right)
	default:
		return 0, fmt.Errorf("unsupported vector metric %d", metric)
	}
}

// SQ8Vector stores an affine 8-bit scalar quantization of a float32 vector:
// reconstructed[i] ≈ Min + Scale * float32(Codes[i]).
type SQ8Vector struct {
	Min   float32
	Scale float32
	Codes []uint8
}

// SQ8Quantize encodes a float32 slice into 8-bit affine scalar quantization.
func SQ8Quantize(vec []float32) SQ8Vector {
	if len(vec) == 0 {
		return SQ8Vector{}
	}
	minV, maxV := vec[0], vec[0]
	for _, v := range vec[1:] {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	span := maxV - minV
	codes := make([]uint8, len(vec))
	if span == 0 {
		return SQ8Vector{Min: minV, Scale: 0, Codes: codes}
	}
	scale := span / 255.0
	invScale := 255.0 / span
	for i, v := range vec {
		q := math.Round(float64((v - minV) * invScale))
		if q < 0 {
			q = 0
		} else if q > 255 {
			q = 255
		}
		codes[i] = uint8(q)
	}
	return SQ8Vector{Min: minV, Scale: scale, Codes: codes}
}

// SQ8L2Distance computes the approximate Euclidean L2 distance and conservative
// lower bound (d_sq8 - errBound) between query and an SQ8Vector for exact f32 reranking.
func SQ8L2Distance(query []float32, qvec SQ8Vector) (approx float64, lowerBound float64) {
	n := min(len(query), len(qvec.Codes))
	if n == 0 {
		return 0, 0
	}
	minF := float64(qvec.Min)
	scaleF := float64(qvec.Scale)
	var sum float64
	for i := 0; i < n; i++ {
		recon := minF + scaleF*float64(qvec.Codes[i])
		diff := float64(query[i]) - recon
		sum += diff * diff
	}
	approx = math.Sqrt(sum)
	// Per-coordinate max quantization error is scale/2, so L2 error <= sqrt(n) * scale / 2.
	errBound := math.Sqrt(float64(n)) * scaleF * 0.5
	lowerBound = approx - errBound
	if lowerBound < 0 {
		lowerBound = 0
	}
	return approx, lowerBound
}
