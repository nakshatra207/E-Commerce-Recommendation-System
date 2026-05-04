package com.ecommerce.recommendation;

import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Second-pass Mapper for item-based collaborative filtering.
 *
 * Input: output from the first-pass reducer — lines of the form
 *   product_id  user_rating:user_id:rating
 *
 * Emits: (user_id, product_id:rating) so that the second-pass reducer
 * receives all (product, rating) pairs for each user and can compute
 * pairwise cosine similarity between products that share users.
 */
public class ItemSimilarityMapper extends Mapper<Object, Text, Text, Text> {

    private Text outKey = new Text();
    private Text outValue = new Text();

    @Override
    public void map(Object key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.isEmpty()) return;

        // Input format from first-pass: product_id\tuser_rating:user_id:rating
        String[] parts = line.split("\t");
        if (parts.length != 2) return;

        String productId = parts[0].trim();
        String valPart = parts[1].trim();

        // Only process user_rating lines (skip stats lines)
        if (valPart.startsWith("user_rating:")) {
            String[] ratingParts = valPart.substring("user_rating:".length()).split(":");
            if (ratingParts.length == 2) {
                String userId = ratingParts[0].trim();
                String rating = ratingParts[1].trim();
                outKey.set(userId);
                outValue.set(productId + ":" + rating);
                context.write(outKey, outValue);
            }
        }
    }
}
