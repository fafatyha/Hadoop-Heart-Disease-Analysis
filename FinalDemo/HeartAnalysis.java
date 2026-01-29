import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class HeartAnalysis {

    // Mapper Class
    public static class CholesterolMapper extends Mapper<Object, Text, Text, IntWritable> {
        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();

            // Skip header or empty lines
            if (line.contains("age") || line.trim().isEmpty()) {
                return;
            }

            // Split by whitespace (handling gaps between columns)
            String[] columns = line.trim().split("\\s+");

            // Ensure data has at least 3 columns: Age(0), Sex(1), Chol(2)
            if (columns.length >= 3) {
                try {
                    // Extract Sex (Index 1) and Cholesterol (Index 2)
                    String sex = columns[1].trim(); 
                    int chol = Integer.parseInt(columns[2].trim()); 
                    
                    context.write(new Text(sex), new IntWritable(chol));
                } catch (Exception e) {
                    // Ignore malformed data
                }
            }
        }
    }

    // Reducer Class
    public static class CholesterolReducer extends Reducer<Text, IntWritable, Text, DoubleWritable> {
        public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
            double totalCholesterol = 0;
            int count = 0;

            // Calculate total cholesterol for each gender
            for (IntWritable val : values) {
                totalCholesterol += val.get();
                count++;
            }

            // Calculate and write the average
            if (count > 0) {
                double average = totalCholesterol / count;
                context.write(key, new DoubleWritable(average));
            }
        }
    }

    // Main Driver
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Heart Disease Analysis");

        job.setJarByClass(HeartAnalysis.class);
        job.setMapperClass(CholesterolMapper.class);
        job.setReducerClass(CholesterolReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
