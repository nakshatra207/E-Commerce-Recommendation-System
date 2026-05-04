package com.ecommerce.recommendation;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

/**
 * Two-pass collaborative filtering driver.
 *
 * Pass 1: CollaborativeFilteringMapper + CollaborativeFilteringReducer
 *   Emits per-product user-rating vectors.
 *
 * Pass 2: ItemSimilarityMapper + ItemSimilarityReducer
 *   Computes pairwise cosine similarity between products.
 *
 * Usage:
 *   hadoop jar cf.jar TwoPassCFDriver <input> <intermediate> <output>
 */
public class TwoPassCFDriver {

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();

        conf.set("mapreduce.map.memory.mb", "4096");
        conf.set("mapreduce.reduce.memory.mb", "8192");
        conf.set("mapreduce.map.java.opts", "-Xmx3072m");
        conf.set("mapreduce.reduce.java.opts", "-Xmx6144m");
        conf.setInt("recommendation.top.n.products", 20);
        conf.setFloat("recommendation.similarity.threshold", 0.05f);
        conf.setInt("recommendation.min.common.users", 2);

        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();

        if (otherArgs.length != 3) {
            System.err.println("Usage: TwoPassCFDriver <input> <intermediate> <output>");
            System.exit(2);
        }

        // ---- Pass 1: extract user-rating vectors per product ----
        Job pass1 = Job.getInstance(conf, "CF Pass 1 - Rating Vectors");
        pass1.setJarByClass(TwoPassCFDriver.class);
        pass1.setMapperClass(CollaborativeFilteringMapper.class);
        pass1.setReducerClass(CollaborativeFilteringReducer.class);
        pass1.setMapOutputKeyClass(Text.class);
        pass1.setMapOutputValueClass(Text.class);
        pass1.setOutputKeyClass(Text.class);
        pass1.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(pass1, new Path(otherArgs[0]));
        FileOutputFormat.setOutputPath(pass1, new Path(otherArgs[1]));
        pass1.setNumReduceTasks(10);

        if (!pass1.waitForCompletion(true)) {
            System.err.println("Pass 1 failed");
            System.exit(1);
        }

        // ---- Pass 2: compute pairwise cosine similarity ----
        Configuration conf2 = new Configuration(conf);
        conf2.setInt("recommendation.min.common.users", 2);

        Job pass2 = Job.getInstance(conf2, "CF Pass 2 - Item Similarity");
        pass2.setJarByClass(TwoPassCFDriver.class);
        pass2.setMapperClass(ItemSimilarityMapper.class);
        pass2.setReducerClass(ItemSimilarityReducer.class);
        pass2.setMapOutputKeyClass(Text.class);
        pass2.setMapOutputValueClass(Text.class);
        pass2.setOutputKeyClass(Text.class);
        pass2.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(pass2, new Path(otherArgs[1]));
        FileOutputFormat.setOutputPath(pass2, new Path(otherArgs[2]));
        pass2.setNumReduceTasks(10);

        System.exit(pass2.waitForCompletion(true) ? 0 : 1);
    }
}
