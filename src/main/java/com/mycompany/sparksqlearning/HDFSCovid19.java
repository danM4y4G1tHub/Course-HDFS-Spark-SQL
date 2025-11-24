package com.mycompany.sparksqlearning;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;

public class HDFSCovid19 {
  private Dataset<Row> dataFrame;
  private SparkSession sparkSession;

  public HDFSCovid19(SparkSession sparkSession) {
    this.dataFrame = sparkSession.read()
            .option("header", true)
            .option("inferSchema", "true")
            .csv(FilePath.path + "\\covid_autopesquisa.csv");
  }

  /*
    1) Cree un Dataframe a partir del fichero e imprima en pantalla su esquema y las 10
    primeras filas.
   */
  public void printDataFrameSchema() {
    this.dataFrame.printSchema();
  }

  public void printNRows(int rows) {
    this.dataFrame.show(rows);
  }

  /*
    2) Elimine las filas que tengan columnas con valores ausentes.
  */
  public void removeRowsWithColumnsContainsEmptyValues() {
    long totalRows = dataFrame.count();

    System.out.println("Total rows (empty columns included) -> " + totalRows);

    dataFrame = dataFrame.na().drop();
    totalRows = dataFrame.count();

    System.out.println("Total rows (empty columns removed) -> " + totalRows);
  }

  /*
    3) Imprima el número de filas y columnas del Dataframe.
  */
  public void printRowsAndColumnsNumber() {
    long columns = dataFrame.columns().length;
    long rows = dataFrame.count();

    System.out.println("Total rows -> " + rows + ", Total columns -> " + columns);
  }

  /*
    4) Muestre el nombre, edad, sexo y policlínico de las 50 primeras personas,
    ordenadas por la edad.
  */
  public void printPeopleSortedData(int take) {
    Dataset<Row> sortedPeople = dataFrame.select(col("Nombre"), col("Sexo"),
            col("Policlinico")).sort("Edad");

    sortedPeople.show(take);
  }

  /*
    5) Muestre aquellas personas que han sido contacto con positivos.
  */
  public Dataset<Row> positiveContactPeople() {
    return dataFrame.filter(col("Contacto con Positivo").equalTo("Si"));
  }

  /*
    6) Muestre la cantidad de personas que han sido contacto con positivos.
  */
  public void printQuantityPositiveContactPeople() {
    long positives = positiveContactPeople().count();

    System.out.println("Quantity of positive contacts -> " + positives);
  }

  /*
    7) Muestre aquellas personas que tienen al menos una enfermedad peligrosa que
    pueda traer complicaciones si se enferman de la Covid-19: [Hipertensión,
    Insuficiencia Cardiaca, Enfermedad Coronaria, Cáncer, Diabetes, VIH]
  */
  public void printPeopleWithOneDangerousDecease() {
    Dataset<Row> dangerousDecease = dataFrame.filter(
            col("Hipertension").equalTo("Si")
                    .or(col("Insuficiencia Cardiaca").equalTo("Si"))
                    .or(col("Enfermedad Coronaria").equalTo("Si"))
                    .or(col("Cancer").equalTo("Si"))
                    .or(col("Diabetes").equalTo("Si"))
                    .or(col("VIH").equalTo("Si"))
    );

    dangerousDecease.show();
  }

  /*
    8) Muestre el promedio de edad de las personas diabéticas con sexo femenino.
  */
  public void printDiabetesFemaleAverage() {
    Dataset<Row> femaleAgeAVG = dataFrame.filter(col("Sexo").equalTo("F")).
            agg(avg("Edad").as("average_age_for_females"));

    femaleAgeAVG.show();
  }

  /*
    9) Muestre las personas que al menos tengan un síntoma de la Covid-19: [Fiebre,
    Dolor de Garganta, Dolor de Cabeza, Tos, Falta de Aire]
   */
  public void printPeopleWithCovidSymptoms() {
    Dataset<Row> covidSymptom = dataFrame.filter(
            col("Fiebre").equalTo("Si")
                    .or(col("Dolor de Garganta").equalTo("Si"))
                    .or(col("Dolor de Cabeza").equalTo("Si"))
                    .or(col("Tos").equalTo("Si"))
                    .or(col("Falta de Aire").equalTo("Si"))
    );

    covidSymptom.show();
  }

  /*
    10) Por sexo muestre cuantas personas han viajado.
  */
  public void printTravelersBySex() {
    Dataset<Row> travelersBySex = dataFrame.groupBy("Sexo").count();

    travelersBySex.show();
  }
}
