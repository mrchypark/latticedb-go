package latticedb_test

import (
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestFTSCJKBigramTrigramDFPruningAndHighlight(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fts_cjk.ltdb")
	db, err := latticedb.Open(path, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	var idKR, idJP, idCode, idCommon1, idCommon2 latticedb.NodeID
	if err := db.Update(func(tx *latticedb.Tx) error {
		mk := func(text string) (latticedb.NodeID, error) {
			n, err := tx.CreateNode(latticedb.CreateNodeOptions{Labels: []string{"Doc"}, Properties: map[string]any{"text": text}})
			if err != nil {
				return 0, err
			}
			if err := tx.FTSIndex(n.ID, text); err != nil {
				return 0, err
			}
			return n.ID, nil
		}
		var err error
		idKR, err = mk("임베디드 그래프 데이터베이스 메모리 엔진 commonword")
		if err != nil {
			return err
		}
		idJP, err = mk("グラフデータベースの高速検索 commonword")
		if err != nil {
			return err
		}
		idCode, err = mk("PageVectorNodeCache implementation commonword")
		if err != nil {
			return err
		}
		idCommon1, err = mk("unrelated filler document commonword")
		if err != nil {
			return err
		}
		idCommon2, err = mk("another filler document commonword")
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	_ = idCommon1
	_ = idCommon2

	// 1. Korean CJK bigram BM25 search (#287)
	krRes, err := db.FTSSearch("데이터베이스", latticedb.FTSSearchOptions{
		Limit:    5,
		Scoring:  latticedb.FTSScoringBM25,
		Analyzer: latticedb.FTSAnalyzerCJKBigram,
	})
	if err != nil {
		t.Fatalf("FTSSearch KR: %v", err)
	}
	if len(krRes) == 0 || krRes[0].NodeID != idKR {
		t.Fatalf("KR CJK search = %+v, want top %d", krRes, idKR)
	}

	// 2. Japanese CJK bigram BM25 search (#287)
	jpRes, err := db.FTSSearch("高速検索", latticedb.FTSSearchOptions{
		Limit:    5,
		Scoring:  latticedb.FTSScoringBM25,
		Analyzer: latticedb.FTSAnalyzerCJKBigram,
	})
	if err != nil {
		t.Fatalf("FTSSearch JP: %v", err)
	}
	if len(jpRes) == 0 || jpRes[0].NodeID != idJP {
		t.Fatalf("JP CJK search = %+v, want top %d", jpRes, idJP)
	}

	// 3. Trigram substring recall for camelCase identifier (#287)
	triRes, err := db.FTSSearch("VectorNode", latticedb.FTSSearchOptions{
		Limit:    5,
		Scoring:  latticedb.FTSScoringBM25,
		Analyzer: latticedb.FTSAnalyzerTrigram,
	})
	if err != nil {
		t.Fatalf("FTSSearch Trigram: %v", err)
	}
	if len(triRes) == 0 || triRes[0].NodeID != idCode {
		t.Fatalf("Trigram search = %+v, want top %d", triRes, idCode)
	}

	// 4. DF selective term pruning: commonword appears in 5/5 (100%) docs -> pruned by MaxTermDFRatio=0.5 (#287)
	prunedRes, err := db.FTSSearch("commonword implementation", latticedb.FTSSearchOptions{
		Limit:          10,
		Scoring:        latticedb.FTSScoringBM25,
		Analyzer:       latticedb.FTSAnalyzerStandard,
		MaxTermDFRatio: 0.5,
		MaxQueryTerms:  1,
	})
	if err != nil {
		t.Fatalf("FTSSearch DF pruned: %v", err)
	}
	if len(prunedRes) != 1 || prunedRes[0].NodeID != idCode {
		t.Fatalf("DF pruned search = %+v, want only [%d]", prunedRes, idCode)
	}

	// 5. FTSHighlight snippet extraction (P0-8)
	snippet := latticedb.FTSHighlight("임베디드 그래프 데이터베이스 메모리 엔진", "데이터베이스", latticedb.HighlightOptions{})
	if !strings.Contains(snippet, "<em>데이터베이스</em>") {
		t.Fatalf("FTSHighlight = %q, want highlighted <em>데이터베이스</em>", snippet)
	}

	// 6. ParseFTSQuery (P1-6)
	parsed := latticedb.ParseFTSQuery(`"exact phrase" -spam graph* memory`)
	if len(parsed.Phrases) != 1 || len(parsed.ExcludedTerms) != 1 || len(parsed.Prefixes) != 1 || parsed.Prefixes[0] != "graph" {
		t.Fatalf("ParseFTSQuery = %+v", parsed)
	}
}
