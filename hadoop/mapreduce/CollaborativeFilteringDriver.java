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
 * Driver class for collaborative filtering MapReduce job.
 * 
 * Usage: hadoop jar collaborative-filtering.jar CollaborativeFilteringDriver input_path output_path
 * 
 * Input format: user_id,product_id,rating
 * Output format: 
 *   - For users: user_id,product_id:predicted_rating
 *   - For products: product_id,similar_product_id:similarity_score
 */
public class CollaborativeFilteringDriver {
    
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        
        // Set configuration parameters for recommendation system
        conf.set("mapreduce.map.memory.mb", "4096");
        conf.set("mapreduce.reduce.memory.mb", "8192");
        conf.set("mapreduce.map.java.opts", "-Xmx3072m");
        conf.set("mapreduce.reduce.java.opts", "-Xmx6144m");
        
        // Set custom parameters for collaborative filtering
        conf.setInt("recommendation.top.n.users", 50);  // Top similar users to consider
        conf.setInt("recommendation.top.n.products", 20); // Top similar products to find
        conf.setFloat("recommendation.similarity.threshold", 0.1f); // Minimum similarity threshold
        conf.setInt("recommendation.min.common.users", 2); // Minimum common users for similarity
        
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();
        
        if (otherArgs.length != 2) {
            System.err.println("Usage: CollaborativeFilteringDriver <input> <output>");
            System.exit(2);
        }
        
        Job job = Job.getInstance(conf, "E-Commerce Collaborative Filtering");
        job.setJarByClass(CollaborativeFilteringDriver.class);
        
        // Set mapper and reducer classes
        job.setMapperClass(CollaborativeFilteringMapper.class);
        job.setReducerClass(CollaborativeFilteringReducer.class);
        
        // Set output types
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        
        // Set input and output paths
        FileInputFormat.addInputPath(job, new Path(otherArgs[0]));
        FileOutputFormat.setOutputPath(job, new Path(otherArgs[1]));
        
        // Set number of reducers based on cluster size
        job.setNumReduceTasks(10);
        
        // Enable compression for map output
        conf.set("mapreduce.map.output.compress", "true");
        conf.set("mapreduce.map.output.compress.codec", "org.apache.hadoop.io.compress.SnappyCodec");
        
        // Enable speculative execution
        conf.setBoolean("mapreduce.map.speculative", true);
        conf.setBoolean("mapreduce.reduce.speculative", true);
        
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
