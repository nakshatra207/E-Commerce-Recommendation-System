package com.ecommerce.recommendation;

import java.io.IOException;
import java.util.StringTokenizer;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Mapper.Context;

/**
 * Mapper for collaborative filtering using item-based approach.
 * Input: user_id,product_id,rating
 * Output: (user_id,product_id:rating) and (product_id,user_id:rating)
 */
public class CollaborativeFilteringMapper extends Mapper<LongWritable, Text, Text, Text> {
    
    private Text userKey = new Text();
    private Text productKey = new Text();
    private Text userValue = new Text();
    private Text productValue = new Text();
    
    @Override
    public void map(LongWritable key, Text value, Context context) 
            throws IOException, InterruptedException {
        
        // Parse input line: user_id,product_id,rating
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        
        String[] parts = line.split(",");
        if (parts.length < 3) {
            return; // Skip malformed lines
        }
        
        try {
            String userId = parts[0].trim();
            String productId = parts[1].trim();
            double rating = Double.parseDouble(parts[2].trim());
            
            // Validate data
            if (userId.isEmpty() || productId.isEmpty() || rating < 0 || rating > 5) {
                return;
            }
            
            // Emit user-centric view: (user_id, product_id:rating)
            userKey.set(userId);
            userValue.set(productId + ":" + rating);
            context.write(userKey, userValue);
            
            // Emit product-centric view: (product_id, user_id:rating)
            productKey.set(productId);
            productValue.set(userId + ":" + rating);
            context.write(productKey, productValue);
            
        } catch (NumberFormatException e) {
            // Skip lines with invalid ratings
            System.err.println("Invalid rating format in line: " + line);
        }
    }
}
