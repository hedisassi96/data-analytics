package main

import "fmt"

func main() {

	d, err := ImportDatasetFromCSV("../data/transactions.csv")
	if err != nil {
		panic(fmt.Sprintf("Error encountered while importing dataset %v", err))
	}

	for _, name := range d.GetColumnNames() {
		println(name)
	}

	for _, sum := range d.SumColumnGroupedBy("amount", "channel"){
		println(sum)
	}
}