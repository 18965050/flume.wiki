## Flume简单介绍

Flume是一个分布式, 可靠的数据集中框架. 一般用于日志整理归档, 用户行为数据集中等方面. 

关于Flume的详细介绍, 可参考 [UsingFlume学习小结](https://github.com/18965050/usingflumecode/wiki "UsingFlume学习小结")

Flume由Agent组成, Agent之间可以相互串联形成Agent链. Agent由如下组件组成:
- Source: 负责事件(Event)接收
- Channel: 从Source接收Event并暂存, 直到被Sink消费掉
- Sink: 负责Event消费或转发到下一个Event

![Agent组成](attachment/img/flume-arch.png)  

Flume Agent各组件之间传递的消息或事件对应的是 `org.apache.flume.Event` 对象.Event包含两部分: 消息体(Body)和消息头(Header).消息体为字节数组, 消息头为Map<String, String>结构. 

Source, Channel, Sink之间的对应关系为:
- 一个Source可对应多个Channel,Source和Channel之间的Event处理由ChannelProcessor进行. ChannelProcessor对象有一个ChannelSelector属性. Flume默认提供了ReplicatingChannelSelector和MultiplexingChannelSelector

- Source可配置多个拦截器(Interceptor).拦截器由拦截器链统一管理做数据过滤

- Source有两种类型: EventDrivenSource和PollableSource. 前者在自己的线程中进行Event接收和推送到Channel中, 后者由框架统一做轮询处理, 当Event准备好时,返回 PollableSource.Status.READY,使得消息被处理;否则返回 PollableSource.Status.BACKOFF

- Source和Channel之间数据完整性由事务来保障, 可保障AT_LEAST类型的完整性

- Channel用于Event的暂存, 起到蓄水池的作用. Flume默认提供的Channel有MemoryChannel(flume-ng-core包中), FileChannel(flume-file-channel), JdbcChannel(flume-jdbc-channel), KafkaChannel(flume-kafka-channel) 等

- Sink只有轮询(Polling)这一种类型(理由也很简单: 如果存在事件驱动类型的Sink, 则Flume起不到蓄水池的作用). 

## 整体流程分析

**<font color="red">下面流程图如看不清楚, 可git clone wiki项目, 使用astah uml工具打开attachment/uml/flume.asta 文件</font>**

### 启动配置
要运行Flume, 需要先进行Agent配置(包括Source, Channel, Sink等). Flume配置文件以属性文件(Properties)的方式进行配置, 以点号(".")进行层次结构配置

Flume启动脚本为`${FLUME_HOME}/bin/flume-ng`, 此脚本有两个作用: 启动Agent或模拟Avro Client给AvroSource发送Event.

参数说明:
![flume-ng-help](attachment/img/flume-ng-help.png) 

环境参数可配置在 `flume-ng`命令 `--conf/-c` 参数配置的目录下的flume-env.sh脚本中. 比如可配置成:
```
JAVA_OPTS=" -Xms512m -Xmx512m -Xdebug -Xnoagent -Xrunjdwp:transport=dt_socket,server=y,suspend=y,address=1234 "
```

### Agent启动流程

![Agent启动流程](attachment/img/agent-startup-workflow.png) 

### Source部分
Flume Source分为EventDrivenSource和PollableSource, 涉及到的类有: 

![Source部分的类图](attachment/img/source-class-hierarchy.png) 


Source启动流程如下:

![Source流程](attachment/img/source-workflow.png) 

### 事务
Flume中的事务分为Source-Channel的事务和Channel-Sink的事务. 两者都是通过ChannelProcessor.postEvent()/postEventBatch()来进行事务控制. 前者一个事务对应单个Event, 后者一个事务对应多个(批次)Event.

Flume中默认的Channel(MemoryChannel, FileChannel)均已实现相应的事务控制. 分为被MemoryTransaction和FileBackedTransaction

Flume中事务的相关类如下:

![Source流程](attachment/img/transaction-class-hierarchy.png) 

### Sink部分
- 和Source-Channel Event传输走事务不同, Channel-Sink部分是否使用事务是可选的. 且事务的控制也是在具体Sink实现类中进行. 

- Sink只有轮询一种类型. 轮询控制在PollingRunner线程(线程名为 SinkRunner-PollingRunner-<SinkProcess类名>)中进行. 

![Sink流程](attachment/img/sink-workflow.png)  