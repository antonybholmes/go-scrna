package scrna

type (
	Idtype struct {
		Id   string `json:"id"`
		Name string `json:"name"`
	}

	NameValueType struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	}

	Species  = Idtype
	GexValue = Idtype

	// type GexType string

	// const (
	// 	GEX_TYPE_RNA_SEQ        GexType = "RNA-seq"
	// 	GEX_TYPE_RNA_MICROARRAY GexType = "Microarray"
	//)

	Dataset struct {
		Id       string `json:"id"`
		Name     string `json:"name"`
		Species  string `json:"species"`
		Assembly string `json:"assembly"`
		//Url         string `json:"-"`
		Institution string `json:"institution"`
		Description string `json:"description"`
		Cells       int    `json:"cells"`
	}

	Sample struct {
		Id       string          `json:"id"`
		Name     string          `json:"name"`
		AltNames []string        `json:"altNames"`
		Metadata []NameValueType `json:"metadata"`
	}

	Gene struct {
		Id         string `json:"id"`
		Ensembl    string `json:"geneId"`
		GeneSymbol string `json:"geneSymbol"`
		Url        string `json:"-"`
		Offset     int64  `json:"-"`
		Size       int64  `json:"-"`
	}

	ClusterMetadata struct {
		//Id          string `json:"-"`
		Name        string `json:"name"`
		Value       string `json:"value"`
		Description string `json:"description,omitempty"`
		//Color       string `json:"color,omitempty"`
	}

	Cluster struct {
		Metadata  map[string]string `json:"metadata,omitempty"`
		Id        string            `json:"id"`
		Color     string            `json:"color"`
		Name      string            `json:"name"`
		Label     int               `json:"label"`
		CellCount int               `json:"cells"`
	}

	Pos struct {
		X float64 `json:"x"`
		Y float64 `json:"y"`
	}

	SingleCell struct {
		Sample  string `json:"sample"`
		Barcode string `json:"barcode,omitempty"`
		Pos
		Cluster int `json:"cluster"`
	}

	DatasetMetadata struct {
		Dataset  string        `json:"dataset"`
		Clusters []*Cluster    `json:"clusters"`
		Cells    []*SingleCell `json:"cells"`
	}

	//  RNASeqGex struct {
	// 	Dataset int     `json:"dataset"`
	// 	Sample  int     `json:"sample"`
	// 	Gene    int     `json:"gene"`
	// 	Counts  int     `json:"counts"`
	// 	TPM     float32 `json:"tpm"`
	// 	VST     float32 `json:"vst"`
	// }

	//  MicroarrayGex struct {
	// 	Dataset int     `json:"dataset"`
	// 	Sample  int     `json:"sample"`
	// 	Gene    int     `json:"gene"`
	// 	RMA     float32 `json:"vst"`
	// }

	ResultSample struct {
		//Dataset int     `json:"dataset"`
		Id string `json:"id"`
		//Gene    int     `json:"gene"`
		//Counts int     `json:"counts"`
		////TPM    float32 `json:"tpm"`
		//VST    float32 `json:"vst"`
		Value float32 `json:"value"`
	}
)

// approx size of dataset
const (
	DatasetSize = 500
)

// const DATASETS_SQL = `SELECT
// 	name
// 	FROM datasets
// 	ORDER BY datasets.name`

// type GexValue string

// func (sdb *Datasetssdb) GetGenes(genes []string) ([]*GexGene, error) {
// 	db, err := sql.Open("sqlite3", sdb.dir)

// 	if err != nil {
// 		return nil, err
// 	}

// 	defer db.Close()

// 	ret := make([]*GexGene, 0, len(genes))

// 	for _, gene := range genes {
// 		var gexGene GexGene

// 		err := db.QueryRow(GENE_SQL, fmt.Sprintf("%%%s%%", gene)).Scan(&gexGene.Id, &gexGene.GeneId, &gexGene.GeneSymbol)

// 		if err == nil {
// 			ret = append(ret, &gexGene)
// 		}
// 	}

// 	return ret, nil
// }
