// Package dataset lists what is kept from each city dataset and how it is read.
package dataset

import (
	"fmt"
	"strings"
)

type Dataset struct {
	Name  string
	ID    string
	Where string // the bounded slice, chosen for size before any change was measured
	// Columns is the complete list of city columns that may be stored.
	// Anything else is refused, so a new column cannot slip in unreviewed.
	Columns []string
	// Digested columns are free text that may name people. Only a digest is kept.
	Digested []string
	// Key names the columns that identify a record. Several rows may share a
	// key when the city publishes no identifier.
	Key []string
	// StatusColumn holds open or closed wording. Empty when the dataset has none.
	StatusColumn string
	ClosedWords  []string
	OpenWords    []string
	// EventDate is when the thing on the record happened, used to tell an old record.
	EventDate string
	// ProgressColumns change as a case moves along.
	ProgressColumns []string
	// DateColumns hold deadlines or event dates.
	DateColumns []string
}

var All = []Dataset{
	{
		Name: "hpd-violations", ID: "wvxf-dwi5", Where: "boroid='5'",
		Columns:  fields("violationid buildingid boroid block lot class inspectiondate approveddate originalcertifybydate originalcorrectbydate newcertifybydate newcorrectbydate certifieddate ordernumber novid novissueddate currentstatusid currentstatus currentstatusdate novtype violationstatus rentimpairing"),
		Digested: fields("novdescription"), Key: fields("violationid"),
		StatusColumn: "violationstatus", ClosedWords: []string{"close"}, OpenWords: []string{"open"},
		EventDate:       "inspectiondate",
		ProgressColumns: fields("violationstatus currentstatus currentstatusid currentstatusdate certifieddate novissueddate approveddate novid"),
		DateColumns:     fields("inspectiondate approveddate originalcertifybydate originalcorrectbydate newcertifybydate newcorrectbydate certifieddate novissueddate currentstatusdate"),
	},
	{
		Name: "dob-violations", ID: "3h2n-5cm9", Where: "boro='5'",
		Columns:  fields("isn_dob_bis_viol boro bin block lot issue_date violation_type_code violation_number number disposition_date device_number ecb_number violation_category violation_type"),
		Digested: fields("disposition_comments description"), Key: fields("isn_dob_bis_viol"),
		StatusColumn: "violation_category", ClosedWords: []string{"dismissed", "resolved"}, OpenWords: []string{"active"},
		EventDate:       "issue_date",
		ProgressColumns: fields("violation_category disposition_date disposition_comments"),
		DateColumns:     fields("issue_date disposition_date"),
	},
	{
		Name: "restaurant-inspections", ID: "43nn-pn8j",
		// record_date is left out: it is the day the file was built, on every row.
		Columns:         fields("camis boro inspection_date action violation_code violation_description critical_flag score grade grade_date inspection_type"),
		Key:             fields("camis inspection_date violation_code inspection_type"),
		EventDate:       "inspection_date",
		ProgressColumns: fields("grade grade_date"),
		DateColumns:     fields("inspection_date grade_date"),
	},
}

func fields(s string) []string { return strings.Fields(s) }

func ByName(name string) (Dataset, error) {
	for _, d := range All {
		if d.Name == name {
			return d, nil
		}
	}
	return Dataset{}, fmt.Errorf("unknown dataset %q", name)
}

func (d Dataset) UniqueKey() bool { return len(d.Key) == 1 }

// Allowed reports whether a stored column is on the list for this dataset.
func (d Dataset) Allowed(column string) bool {
	for _, c := range d.Columns {
		if c == column {
			return true
		}
	}
	for _, c := range d.Digested {
		if c == column {
			return true
		}
	}
	return false
}
