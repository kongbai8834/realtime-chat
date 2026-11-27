package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"uuid"

	"github.com/gorilla/websocket"
)

//----------------------------------------------------------------
//map 字典 【键】值 括号输入键 查找返回对应的值 如果键不存在返回默认值
//  也可通过 v,ok := map[键] 同时获得值和是否存在
//----------------------------------------------------------------
//chan data_type 管道 用于传输 data_type 类型的数据 chan <-data 塞入数据
// receiver <-chan 接受数据
//对于管道如果不接受或接受不塞入都会导致管道阻塞 死锁
// 相当于当前管道一直在等待 停滞不前
//可以专门设立go的轻量级协程(goroutine)用于处理 让协程完成这个等待操作 主线继续向下进行
/*
	go func(){
		ch<-42
	}()
*/
//----------------------------------------------------------------
// []byte 比特类型的切片 存放内容为字节
//用于读写原始底层字节序列 存放修改
//输出由打印函数/格式符决定
//----------------------------------------------------------------
type ClientManager struct {
	clients    map[*Client]bool
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
}

type Client struct {
	id     string
	socket *websocket.Conn
	send   chan []byte
}

// “符号用于提示json文件把相应的键转重命名，为空时省略
type Message struct {
	Sender    string `json:"sender,omitempty"`
	Recipient string `json:"recipient,omitempty"`
	Content   string `json:"content,omitempty"`
}

// make函数用来创建 chan map 实例
var manager = ClientManager{
	broadcast:  make(chan []byte),
	register:   make(chan *Client),
	unregister: make(chan *Client),
	clients:    make(map[*Client]bool),
}

// manager的start方法 用于服务器启动后会进行的一系列操作
// for 循环用于这个函数一直进行，模拟服务器开启后持续进行这个操作 直到进程销毁
func (manager *ClientManager) start() {
	//死循环 永远值班的接线员
	for {
		//select 同时监听多门 当满足一下条件时协程激活 随机执行满足条件的函数
		//没有满足的时候程序在select这一行冻结
		// 协程等待 线程释放 cpu占用（看线程）为0
		//整个流程如下

		//在管道（channel）上留下登记条（sudog）
		//登记条包含 sendq（等待接受数据的协程队列）和recvq（等待发送数据的协程队列）
		//相当于发货商在记录本（sudog）上记录要给谁 送货/发货 当有货/有空位时 排队执行
		//channel 发现有需求时 不走缓冲区 直接把货物塞进协程寄存器/栈
		//发送方货物发送出去 随后发送方便可以继续做接下来的事
		//调度器使让激活该函数使得select恢复执行

		select {
		//用户上线对应操作
		//
		case conn := <-manager.register:
			manager.clients[conn] = true
			jsonMessage, _ := json.Marshal(&Message{Content: "/A new socket has connected."})
			manager.send(jsonMessage, conn)
			//用户下线对应操作
		case conn := <-manager.unregister:
			if _, ok := manager.clients[conn]; ok {
				close(conn.send)
				delete(manager.clients, conn)
				jsonMessage, _ := json.Marshal(&Message{Content: "/A socket has disconnected."})
				manager.send(jsonMessage, conn)
			}
			//群发消息对应操作
		case message := <-manager.broadcast:
			for conn := range manager.clients {
				select {
				case conn.send <- message:
				default:
					close(conn.send)
					delete(manager.clients, conn)
				}
			}
		}
	}
}

// ClientManager类的send方法函数
// ClientManager参变量manager send 参变量 []byte类 message, Client 类 ignore
// 该函数作用是 客户管理器把消息发给客户 忽略成员除外
func (manager *ClientManager) send(message []byte, ignore *Client) {
	for conn := range manager.clients {
		if conn != ignore {
			conn.send <- message
		}
	}
}

// manager 读取消息方法函数
// Client 本质上不是前端用户而是用户在服务器内的一个载体，方便服务器对用户相关的内容进行处理
// 因此 Client是服务器的一方 read表示 manager读取Client 而Client读取用户发送的消息
// 所以 Client read 即为manager read Client ,client read user
func (c *Client) read() {
	//read函数将要结束时（即下一步执行return时）立即执行这个函数
	//作用：该函数的作用是用户下线 并关闭其长连接ws服务
	//创造缘由：当服务器读取不到用户发送的消息时 表明用户断开连接 因此需要执行该函数以使服务器同步用户断开连接这个消息
	defer func() {
		manager.unregister <- c
		c.socket.Close()
	}()
	//持续监听
	for {
		//把监听到的消息赋给message 把错误消息赋给err
		_, message, err := c.socket.ReadMessage()
		//如果该过程出错 即err不为空时 read函数调用结束 用户重连
		if err != nil {
			break
		}
		//把用户发的消息转换为json形式的信息 json数据兼容个平台，意味着信息在个平台都能正确显示
		jsonMessage, _ := json.Marshal(&Message{Sender: c.id, Content: string(message)})
		//把json形式的信息发给服务器广播管道，这样就可一把用户发来的信息群发
		manager.broadcast <- jsonMessage
	}
}

// manager write Client ,Client write user
// 用户读取信息函数
func (c *Client) write() {
	//当服务器发送不了消息时，（此时是服务器那边出问题了一般为read函数结束使得客户端（c）关闭c.send通道从而触发write函数结束）
	defer func() {
		c.socket.Close()
	}()
	//持续
	for {
		//监听
		select {
		case message, ok := <-c.send:
			//如果服务器发不过来消息
			if !ok {
				//发给用户前端关闭消息，该消息内容为空byte
				c.socket.WriteMessage(websocket.CloseMessage, []byte{})
				//函数结束
				return
			}
			//发给用户前端消息，内容为客户端Client接受的消息
			c.socket.WriteMessage(websocket.TextMessage, message)
		}
	}
}

func main() {
	fmt.Println("Starting application...")
	//服务器启动
	go manager.start()
	//注册路由表把/ws和wsPage关联到一起 即后续收到/ws的url.path时会调用wsPage
	//因此这只是个用于关联函数
	http.HandleFunc("/ws", wsPage)
	//托管前端页面 访问根路径时返回聊天室页面
	http.HandleFunc("/", func(res http.ResponseWriter, req *http.Request) {
		http.ServeFile(res, req, "index.html")
	})
	//启动并监听12345端口上的服务，用默认的路由管理器
	//因为启动了服务所以当访问该端口时，对应的url.path会与路由管理器内的路由串对比，执行相应函数
	//http.ListenAndServe()函数为阻塞函数，没有客户端消息时阻塞，有消息时执行"nil"
	//成功执行无返回，错误执行返回err信息
	//log.Fatal（）打印错误信息，并退出程序
	log.Fatal(http.ListenAndServe(":12345", nil))
}

func wsPage(res http.ResponseWriter, req *http.Request) {
	conn, err := (&websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}).Upgrade(res, req, nil)
	if err != nil {
		// Upgrade already wrote the HTTP error response.
		log.Printf("websocket upgrade failed: %v", err)
		return
	}

	id := uuid.NewV4()

	client := &Client{id: id.String(), socket: conn, send: make(chan []byte)}

	manager.register <- client

	go client.read()
	go client.write()
}
