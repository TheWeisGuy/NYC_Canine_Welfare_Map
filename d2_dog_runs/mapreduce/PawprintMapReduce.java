import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class PawprintMapReduce {
  static List<String> csv(String line) {
    List<String> fields = new ArrayList<>();
    StringBuilder field = new StringBuilder();
    boolean quoted = false;
    for (int i = 0; i < line.length(); i++) {
      char c = line.charAt(i);
      if (c == '"') {
        if (quoted && i + 1 < line.length() && line.charAt(i + 1) == '"') {
          field.append('"'); i++;
        } else quoted = !quoted;
      } else if (c == ',' && !quoted) {
        fields.add(field.toString()); field.setLength(0);
      } else field.append(c);
    }
    if (quoted) return null;
    fields.add(field.toString());
    return fields;
  }
  static boolean header(String s, String dataset) {
    return s.startsWith(dataset.equals("d2") ? "\"objectid\",\"system\"" : "\"zcta5\",\"arealand\"");
  }
  static String field(List<String> f, int index) {
    return index < f.size() ? f.get(index).trim() : "";
  }
  static String geometryType(String s) {
    if (s.startsWith("MULTIPOLYGON")) return "MULTIPOLYGON";
    if (s.startsWith("POLYGON")) return "POLYGON";
    if (s.isEmpty()) return "MISSING";
    return "OTHER";
  }
  static String problem(List<String> f, String dataset) {
    int expected = dataset.equals("d2") ? 16 : 8;
    if (f == null || f.size() != expected) return "INVALID_COLUMN_COUNT";
    if (dataset.equals("d2")) {
      if (!field(f,0).matches("[0-9]+")) return "INVALID_OBJECTID";
      if (field(f,1).isEmpty()) return "MISSING_SYSTEM";
      if (field(f,12).isEmpty()) return "MISSING_NAME";
      if (!field(f,2).startsWith("MULTIPOLYGON") && !field(f,2).startsWith("POLYGON")) return "INVALID_GEOMETRY_TYPE";
    } else {
      if (!field(f,0).matches("[0-9]{5}")) return "INVALID_ZCTA";
      if (!field(f,1).matches("[0-9]+") || !field(f,2).matches("[0-9]+")) return "INVALID_AREA";
      if (!field(f,7).startsWith("MULTIPOLYGON") && !field(f,7).startsWith("POLYGON")) return "INVALID_GEOMETRY_TYPE";
    }
    return "";
  }
  public static class ProfileMapper extends Mapper<LongWritable,Text,Text,LongWritable> {
    private final LongWritable one = new LongWritable(1);
    private String dataset;
    protected void setup(Context context) { dataset = context.getConfiguration().get("pawprint.dataset"); }
    private void emit(Context c, String key) throws IOException, InterruptedException {
      c.write(new Text(key), one);
    }
    protected void map(LongWritable key, Text value, Context c) throws IOException, InterruptedException {
      String line = value.toString();
      if (header(line,dataset)) return;
      List<String> f = csv(line);
      emit(c,"TOTAL_RECORDS");
      int expected = dataset.equals("d2") ? 16 : 8;
      if (f == null || f.size() != expected) { emit(c,"INVALID_COLUMN_COUNT"); return; }
      for (int i = 0; i < expected; i++) if (field(f,i).isEmpty()) emit(c,"MISSING_COLUMN_" + i);
      String error = problem(f,dataset);
      emit(c,error.isEmpty() ? "VALID_RECORDS" : "REJECT_REASON_" + error);
      if (dataset.equals("d2")) {
        emit(c,"BOROUGH_" + field(f,10));
        emit(c,"STATUS_" + field(f,15));
        String zip = field(f,9);
        emit(c,zip.matches("[0-9]{5}") ? "ZIP_SINGLE_VALID" : (zip.isEmpty() ? "ZIP_MISSING" : "ZIP_NONSTANDARD"));
        emit(c,"GEOMETRY_" + geometryType(field(f,2)));
        emit(c,"DOG_AREA_TYPE_" + field(f,11));
      } else {
        emit(c,"GEOMETRY_" + geometryType(field(f,7)));
        emit(c,"ZCTA_PREFIX_" + field(f,0).substring(0,1));
        if (field(f,1).equals("0")) emit(c,"ZERO_LAND_AREA");
      }
    }
  }
  public static class SumReducer extends Reducer<Text,LongWritable,Text,LongWritable> {
    protected void reduce(Text key, Iterable<LongWritable> values, Context c) throws IOException, InterruptedException {
      long total = 0;
      for (LongWritable v : values) total += v.get();
      c.write(key,new LongWritable(total));
    }
  }
  public static class CleanMapper extends Mapper<LongWritable,Text,NullWritable,Text> {
    private MultipleOutputs<NullWritable,Text> outputs;
    private String dataset;
    protected void setup(Context c) {
      dataset = c.getConfiguration().get("pawprint.dataset");
      outputs = new MultipleOutputs<>(c);
    }
    protected void map(LongWritable key, Text value, Context c) throws IOException, InterruptedException {
      String line = value.toString();
      if (header(line,dataset)) return;
      List<String> f = csv(line);
      String error = problem(f,dataset);
      if (!error.isEmpty()) {
        outputs.write("rejected",NullWritable.get(),new Text(error + "\t" + line));
        c.getCounter("Pawprint","REJECTED").increment(1);
        return;
      }
      StringBuilder cleaned = new StringBuilder();
      for (int i = 0; i < f.size(); i++) {
        if (i > 0) cleaned.append('\t');
        cleaned.append(field(f,i).replace('\t',' ').replace('\n',' '));
      }
      c.write(NullWritable.get(),new Text(cleaned.toString()));
      c.getCounter("Pawprint","ACCEPTED").increment(1);
      if (dataset.equals("d2") && !field(f,9).matches("[0-9]{5}"))
        c.getCounter("Pawprint","ZIP_NEEDS_REVIEW").increment(1);
    }
    protected void cleanup(Context c) throws IOException, InterruptedException {
      outputs.close();
    }
  }
  public static void main(String[] args) throws Exception {
    if (args.length != 4 || !(args[0].equals("profile") || args[0].equals("clean")) ||
        !(args[1].equals("d2") || args[1].equals("d4"))) {
      System.err.println("Usage: PawprintMapReduce <profile|clean> <d2|d4> <input> <output>");
      System.exit(2);
    }
    boolean profile = args[0].equals("profile");
    Configuration conf = new Configuration();
    conf.set("pawprint.dataset",args[1]);
    Job job = Job.getInstance(conf,"Pawprint " + args[0] + " " + args[1]);
    job.setJarByClass(PawprintMapReduce.class);
    FileInputFormat.addInputPath(job,new Path(args[2]));
    FileOutputFormat.setOutputPath(job,new Path(args[3]));
    if (profile) {
      job.setMapperClass(ProfileMapper.class);
      job.setCombinerClass(SumReducer.class);
      job.setReducerClass(SumReducer.class);
      job.setMapOutputKeyClass(Text.class);
      job.setMapOutputValueClass(LongWritable.class);
      job.setOutputKeyClass(Text.class);
      job.setOutputValueClass(LongWritable.class);
    } else {
      job.setMapperClass(CleanMapper.class);
      job.setNumReduceTasks(0);
      job.setOutputKeyClass(NullWritable.class);
      job.setOutputValueClass(Text.class);
      MultipleOutputs.addNamedOutput(job,"rejected",TextOutputFormat.class,NullWritable.class,Text.class);
    }
    System.exit(job.waitForCompletion(true) ? 0 : 1);
  }
}
