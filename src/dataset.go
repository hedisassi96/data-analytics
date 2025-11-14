package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"os"
	"runtime"
	"strconv"
)

type Dataset interface {
	GetColumnNames() []string
	SumColumnGroupedBy(sumColumnName string, groupingColumnName string) []float64
}

func ImportDatasetFromCSV(filePath string) (Dataset, error) {
	columnNames := getCsvColumns(filePath)
	dataset := new(dataset)
	dataset.columns = columnNames
	dataset.filePath = filePath

	columnsMapping := make(map[string]int)
	for i, name := range columnNames {
		columnsMapping[name] = i
	}

	dataset.columnsMapping = columnsMapping

	return dataset, nil
}

func getCsvColumns(filePath string) []string {
	f, err := os.Open(filePath)
	if err != nil {
		log.Fatal("Unable to read input file "+filePath, err)
	}
	defer f.Close()

	csvReader := csv.NewReader(f)
	columnNames, err := csvReader.Read()
	if err != nil {
		log.Fatal("Unable to parse file as CSV for "+filePath, err)
	}

	return columnNames
}

type dataset struct {
	filePath       string
	columns        []string
	columnsMapping map[string]int
}

func (d *dataset) GetColumnNames() []string {
	copiedColumns := make([]string, len(d.columns))
	copy(copiedColumns, d.columns)
	return copiedColumns
}

func (d *dataset) SumColumnGroupedBy(sumColumnName string, groupingColumnName string) []float64 {

	numberOfRoutinesToSpawn := runtime.NumCPU()

	i := make(chan []string)
	outputChannels := make([]chan map[string]float64, 0)

	// creating goroutines and sending them lines to pocess
	for range numberOfRoutinesToSpawn {
		o := make(chan map[string]float64)
		go d.groupingSumWorker(sumColumnName, groupingColumnName, i, o)
		outputChannels = append(outputChannels, o)
	}

	d.processAllLines(i)
	close(i)

	// grouping results from goroutines
	res := make(map[string]float64)
	for _, outputChannel := range outputChannels {
		for {
			output, more := <-outputChannel
			if more {
				for k, v := range output {
					res[k] += v
				}
			} else {
				break
			}
		}
	}

	output := make([]float64, len(res))
	for _, v := range res {
		output = append(output, v)
	}
	return output
}

func (d *dataset) processAllLines(channel chan []string) {
	f, err := os.Open(d.filePath)
	if err != nil {
		log.Fatal("Unable to read input file "+d.filePath, err)
	}
	defer f.Close()

	csvReader := csv.NewReader(f)

	// skip column names line
	_, err = csvReader.Read()
	if err != nil {
		log.Fatal("Unable to parse file as CSV for "+d.filePath, err)
	}

	for {
		line, readingError := csvReader.Read()
		if readingError == io.EOF {
			return
		}
		if readingError != nil {
			log.Fatal("Unable to parse file as CSV for "+d.filePath, err)
		}

		channel <- line
	}
}

func (d *dataset) groupingSumWorker(sumColumnName string, groupingColumnName string, i chan []string, o chan map[string]float64) {

	res := make(map[string]float64)

	indexAverage := d.getIndexForColumn(sumColumnName)
	indexGrouping := d.getIndexForColumn(groupingColumnName)

	for {
		line, more := <-i
		if more {

			group := line[indexGrouping]
			stringValue := line[indexAverage]
			value, err := strconv.ParseFloat(stringValue, 64)
			if err != nil {
				panic(fmt.Sprintf("Value impossible to convert to float64, %s", stringValue))
			}

			res[group] += value
		} else {
			o <- res
			close(o)
			return
		}
	}
}

func (d *dataset) getIndexForColumn(columnName string) int {
	val, ok := d.columnsMapping[columnName]
	if !ok {
		panic("Unknown column name")
	}
	return val
}
