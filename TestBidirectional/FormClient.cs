using H.Formatters;
using H.Pipes;
using H.Pipes.Bidirectional;
using System;
using System.Threading.Tasks;
using System.Windows.Forms;

namespace WindowsFormsApp
{
    public partial class FormClient : Form
    {
        IPipeBiDiClient client;
        private string PipeName { get; }
        UILogger uILogger;
        public FormClient(string pipeName)
        {
            PipeName = pipeName;
            InitializeComponent();
            uILogger = new UILogger(richTextBoxMessages);
        }

        private void ButtonSend_Click(object sender, EventArgs e)
        {
            // 客户端调用服务端
            var echoResult = client.SendRequest<IpcMsg, IpcMsg>(
                PipeName, "serviceTpoic", new IpcMsg() { MsgId = "uuid", MsgType = "1", Msg = textBoxMessage.Text }, TimeSpan.FromSeconds(10));
            new UILogger(richTextBoxMessages).Info(echoResult.Msg);
        }

        private void btnStart_Click(object sender, EventArgs e)
        {
            client = new PipeBiDiClient(new UILogger(richTextBoxMessages));
            client.StartClient(PipeName, textBox1.Text);
            client.RegisterRequestHandler<IpcMsg, IpcMsg>(
                "clientTopic", HandleRpc);
            client.OnConnected += (s, id) =>
            {
                new UILogger(richTextBoxMessages).Info($"{id} 连接成功");
            };
            client.OnDisconnected += (s, id) =>
            {
                new UILogger(richTextBoxMessages).Info($"{id} 连接断开");
            };
        }
        IpcMsg HandleRpc(IpcMsg msg)
        {
            uILogger.Info($"服务端消息： {msg.Msg}");
            switch (msg.MsgType)
            {
                default:
                    msg.Msg = $"{msg.Msg} 客户端返回了";
                    break;
            }
            return msg;
        }
        private void FormClient_FormClosed(object sender, FormClosedEventArgs e)
        {
            client.Dispose();
        }
    }
}
