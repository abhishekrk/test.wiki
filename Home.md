newSchema <- readCSV(vLDSourceSchemaPath)
#showDF(newSchema)

rtoCol <- select(newSchema,newSchema$Source_ColumnName)

rdf <- as.data.frame(t(collect(rtoCol)))
newe <- createDataFrame(rdf)
showDF(newe)

rdfa <- createDataFrame(as.data.frame(t(as.data.frame(newe))))
showDF(rdfa)