/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hadoop.hive.llap.tez;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;

import com.google.protobuf.ByteString;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.llap.daemon.rpc.LlapDaemonProtocolProtos.EntityDescriptorProto;
import org.apache.hadoop.hive.llap.daemon.rpc.LlapDaemonProtocolProtos.IOSpecProto;
import org.apache.hadoop.hive.llap.daemon.rpc.LlapDaemonProtocolProtos.QueryIdentifierProto;
import org.apache.hadoop.hive.llap.daemon.rpc.LlapDaemonProtocolProtos.SignableVertexSpec;
import org.apache.hadoop.hive.llap.daemon.rpc.LlapDaemonProtocolProtos.UserPayloadProto;
import org.apache.hadoop.mapred.InputFormat;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.tez.common.TezUtils;
import org.apache.tez.dag.api.DataSourceDescriptor;
import org.apache.tez.dag.api.InputDescriptor;
import org.apache.tez.dag.api.InputInitializerDescriptor;
import org.apache.tez.dag.api.ProcessorDescriptor;
import org.apache.tez.dag.api.UserPayload;
import org.apache.tez.dag.records.TezDAGID;
import org.apache.tez.dag.records.TezTaskAttemptID;
import org.apache.tez.dag.records.TezTaskID;
import org.apache.tez.dag.records.TezVertexID;
import org.apache.tez.mapreduce.input.MRInputLegacy;
import org.apache.tez.runtime.api.impl.InputSpec;
import org.apache.tez.runtime.api.impl.OutputSpec;
import org.apache.tez.runtime.api.impl.TaskSpec;
import org.junit.Test;

public class TestConvertersSharedInputConf {

  private static final String SHUFFLE_INPUT = "org.apache.tez.runtime.library.input.OrderedGroupedKVInput";
  private static final QueryIdentifierProto QUERY =
      QueryIdentifierProto.newBuilder().setApplicationIdString("application_1000_0001").setDagIndex(1).build();

  @Test
  public void aMapInputReachesTheDaemonAsTheAmBuiltIt() throws Exception {
    Configuration conf = vertexConf();
    UserPayload input = mrInputPayload(conf);
    TaskSpec task = mapTask(TezUtils.createUserPayloadFromConf(conf), input, shufflePayload());
    SignableVertexSpec.Builder vertex = Converters.constructSignableVertexSpec(task, QUERY, "", "user", "q1");
    int whole = vertex.build().getSerializedSize();

    Converters.shareProcessorConf(vertex);
    SignableVertexSpec sent = SignableVertexSpec.parseFrom(vertex.build().toByteString());
    int confSize = TezUtils.createByteStringFromConf(conf).size();
    assertTrue("the input sends its split settings only",
        sent.getInputSpecs(0).getIoDescriptor().getUserPayload().getUserPayload().size() < 32);
    assertTrue("one configuration less on the wire", sent.getSerializedSize() <= whole - confSize + 32);

    TaskSpec received = Converters.getTaskSpecfromProto(sent, 0, 0, null);
    assertEquals("byte for byte the input payload the AM built", input.getPayload(), payload(received, 0));
    assertEquals(task.getProcessorDescriptor().getUserPayload().getPayload(),
        received.getProcessorDescriptor().getUserPayload().getPayload());
    assertEquals(shufflePayload().getPayload(), payload(received, 1));
  }

  @Test
  public void anInputWhoseConfigurationDiffersIsSentWhole() throws Exception {
    Configuration inputConf = vertexConf();
    UserPayload input = mrInputPayload(inputConf);
    Configuration processorConf = new Configuration(inputConf);
    processorConf.set("hive.processor.only", "true");
    SignableVertexSpec.Builder vertex = Converters.constructSignableVertexSpec(
        mapTask(TezUtils.createUserPayloadFromConf(processorConf), input, shufflePayload()), QUERY, "", "user", "q1");

    Converters.shareProcessorConf(vertex);
    assertEquals(ByteString.copyFrom(input.getPayload()),
        vertex.getInputSpecs(0).getIoDescriptor().getUserPayload().getUserPayload());
  }

  @Test
  public void anInputWhoseConfigurationDiffersInOneByteIsSentWhole() throws Exception {
    Configuration conf = vertexConf();
    UserPayload input = mrInputPayload(conf);
    byte[] processorConf = TezUtils.createByteStringFromConf(conf).toByteArray();
    processorConf[processorConf.length / 2] ^= 1;  // the same length: only the bytes tell them apart
    SignableVertexSpec.Builder vertex = Converters.constructSignableVertexSpec(
        mapTask(UserPayload.create(ByteBuffer.wrap(processorConf)), input, shufflePayload()), QUERY, "", "user", "q1");

    Converters.shareProcessorConf(vertex);
    assertEquals(ByteString.copyFrom(input.getPayload()),
        vertex.getInputSpecs(0).getIoDescriptor().getUserPayload().getUserPayload());
  }

  @Test
  public void onlyMrInputsLeaveTheirConfigurationToTheProcessor() throws Exception {
    Configuration conf = vertexConf();
    UserPayload input = mrInputPayload(conf);
    // a shuffle input carrying the very same bytes is not an MR input: it is sent as it is
    SignableVertexSpec.Builder vertex = Converters.constructSignableVertexSpec(
        mapTask(TezUtils.createUserPayloadFromConf(conf), input, input), QUERY, "", "user", "q1");

    Converters.shareProcessorConf(vertex);
    assertEquals(ByteString.copyFrom(input.getPayload()),
        vertex.getInputSpecs(1).getIoDescriptor().getUserPayload().getUserPayload());
  }

  @Test
  public void theDaemonRestoresMrInputsOnly() {
    // a non-MR payload that happens to start with an empty field 1 reaches the task as it was sent
    ByteString odd = ByteString.copyFrom(new byte[] {0x0A, 0x00, 0x18, 0x01});
    SignableVertexSpec sent = SignableVertexSpec.newBuilder()
        .setQueryIdentifier(QUERY).setVertexIndex(0).setDagName("dag").setVertexName("Map 1")
        .setVertexParallelism(1).setTokenIdentifier("").setUser("user").setHiveQueryId("q1")
        .setProcessorDescriptor(descriptor("MapTezProcessor", ByteString.copyFromUtf8("processor conf")))
        .addInputSpecs(IOSpecProto.newBuilder().setConnectedVertexName("Map 2").setPhysicalEdgeCount(1)
            .setIoDescriptor(descriptor(SHUFFLE_INPUT, odd)))
        .build();
    assertEquals(odd.asReadOnlyByteBuffer(), payload(Converters.getTaskSpecfromProto(sent, 0, 0, null), 0));
  }

  /** A vertex configuration of realistic weight: the plan and the session settings travel in it. */
  private static Configuration vertexConf() {
    Configuration conf = new Configuration(false);
    conf.set("hive.query.id", "q1");
    for (int i = 0; i < 500; ++i) {
      conf.set("hive.setting." + i, "value-" + i);
    }
    return conf;
  }

  /** The MR input payload DagUtils builds for a map vertex whose splits the AM generates; it updates the conf. */
  private static UserPayload mrInputPayload(Configuration conf) {
    DataSourceDescriptor source = MRInputLegacy.createConfigBuilder(conf, NoFilesInputFormat.class).groupSplits(true)
        .setCustomInitializerDescriptor(InputInitializerDescriptor.create("HiveSplitGenerator")).build();
    return source.getInputDescriptor().getUserPayload();
  }

  private static UserPayload shufflePayload() {
    return UserPayload.create(ByteBuffer.wrap(new byte[] {1, 2, 3, 4}));
  }

  private static TaskSpec mapTask(UserPayload processor, UserPayload mrInput, UserPayload secondInput) {
    TezTaskAttemptID attempt = TezTaskAttemptID.getInstance(TezTaskID.getInstance(TezVertexID.getInstance(
        TezDAGID.getInstance(ApplicationId.newInstance(1000, 1), 1), 0), 0), 0);
    List<InputSpec> inputs = List.of(
        new InputSpec("store_sales", InputDescriptor.create(MRInputLegacy.class.getName()).setUserPayload(mrInput), 1),
        new InputSpec("Map 2", InputDescriptor.create(SHUFFLE_INPUT).setUserPayload(secondInput), 1));
    return new TaskSpec(attempt, "dag", "Map 1", 1,
        ProcessorDescriptor.create("MapTezProcessor").setUserPayload(processor), inputs,
        Collections.<OutputSpec>emptyList(), null);
  }

  private static EntityDescriptorProto descriptor(String className, ByteString payload) {
    return EntityDescriptorProto.newBuilder().setClassName(className)
        .setUserPayload(UserPayloadProto.newBuilder().setUserPayload(payload)).build();
  }

  private static ByteBuffer payload(TaskSpec task, int input) {
    return task.getInputs().get(input).getInputDescriptor().getUserPayload().getPayload();
  }

  /** A mapred input format without files: MRInput needs no input paths for it. */
  public static class NoFilesInputFormat implements InputFormat<Void, Void> {
    @Override
    public InputSplit[] getSplits(JobConf job, int numSplits) {
      return new InputSplit[0];
    }

    @Override
    public RecordReader<Void, Void> getRecordReader(InputSplit split, JobConf job, Reporter reporter) {
      throw new UnsupportedOperationException();
    }
  }
}
