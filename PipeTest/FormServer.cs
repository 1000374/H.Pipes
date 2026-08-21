using H.Pipes;
using System;
using System.Collections.Generic;
using System.Windows.Forms;

namespace WindowsFormsApp
{
    public sealed partial class FormServer : Form
    {
        private string PipeName { get; }
        private PipeServer<string> Server { get; }
        private ISet<string> Clients { get; } = new HashSet<string>();

        public FormServer(string pipeName)
        {
            PipeName = pipeName;

            InitializeComponent();
            Server = new PipeServer<string>(PipeName);
            Server.ClientConnected += async (o, args) =>
            {
                Clients.Add(args.Connection.PipeName);
                UpdateClientList();

                AddLine($"{args.Connection.PipeName} connected!");

                try
                {
                    args.Connection.Write("Welcome! You are now connected to the server.");
                }
                catch (Exception exception)
                {
                    OnExceptionOccurred(exception);
                }
            };
            Server.ClientDisconnected += (o, args) =>
            {
                Clients.Remove(args.Connection.PipeName);
                UpdateClientList();

                AddLine($"{args.Connection.PipeName} disconnected!");
            };
            Server.MessageReceived += (o, args) => AddLine($"{args.Connection.PipeName}: {args.Message}");
            Server.ExceptionOccurred += (o, args) => OnExceptionOccurred(args.Exception);
        }

        private void button1_Click(object sender, EventArgs e)
        {
            try
            {
                AddLine("Server starting...");

                Server.Start();

                AddLine("Server is started!");
            }
            catch (Exception exception)
            {
                OnExceptionOccurred(exception);
            }
        }
        private void OnExceptionOccurred(Exception exception)
        {
            Console.WriteLine($"Exception: {exception}");
            //AddLine($"Exception: {exception}");
        }

        private void AddLine(string text)
        {
            richTextBoxMessages.Invoke(new Action(delegate
            {
                richTextBoxMessages.Text += $@"{text}{Environment.NewLine}";
            }));
        }

        private void UpdateClientList()
        {
            listBoxClients.Invoke(new Action(() =>
            {
                listBoxClients.Items.Clear();
                foreach (var client in Clients)
                {
                    listBoxClients.Items.Add(client);
                }
            }));
        }

        private void ButtonSend_Click(object sender, EventArgs e)
        {
            if (string.IsNullOrWhiteSpace(textBoxMessage.Text))
            {
                return;
            }

            try
            {
                AddLine($"Sent to {Server.ConnectedClients.Count} clients");

                Server.Write(textBoxMessage.Text);
            }
            catch (Exception exception)
            {
                OnExceptionOccurred(exception);
            }

            textBoxMessage.Invoke(new Action(delegate
            {
                textBoxMessage.Text = "";
            }));
        }

        private void FormServer_FormClosed(object sender, FormClosedEventArgs e)
        {
            Server.Stop();
        }
    }

}

