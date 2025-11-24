/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */
package com.mycompany.sparksqlearning;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

/**
 * @author Doctorini
 */
public class Main {

  /**
   * @param args the command line arguments
   */
  public static void main(String[] args) {

    SparkConf sparkConf = new SparkConf()
            .setAppName("Covid-19 Database")
            .setMaster("local[*]");

    try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {
      SparkSession sparkSession = SparkSession.builder()
              .sparkContext(sparkContext.sc()).getOrCreate();

      HDFSCovid19 covid19 = new HDFSCovid19(sparkSession);

      System.out.println("Covid-19 Database Schema ->");
      covid19.printDataFrameSchema();
      covid19.printNRows(10);
      covid19.removeRowsWithColumnsContainsEmptyValues();
      covid19.printRowsAndColumnsNumber();
      covid19.printPeopleSortedData(50);
      covid19.positiveContactPeople().show();
      covid19.printQuantityPositiveContactPeople();
      covid19.printPeopleWithOneDangerousDecease();
      covid19.printDiabetesFemaleAverage();
      covid19.printPeopleWithCovidSymptoms();
      covid19.printTravelersBySex();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
